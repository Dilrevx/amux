package bridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/amuxos/amux/internal/agentui"
	"github.com/amuxos/amux/internal/i18n"
	lark "github.com/larksuite/oapi-sdk-go/v3"
)

func TestTurnProcessBubblePostsNativeEventsInOriginalTopic(t *testing.T) {
	type appendBody struct {
		turnBubbleIDs
		Events []turnBubbleEvent `json:"events"`
	}
	published := make(chan appendBody, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal":
			_, _ = w.Write([]byte(`{"code":0,"tenant_access_token":"tenant-token","expire":7200}`))
		case r.URL.Path == turnBubblePath && r.Method == http.MethodPost:
			var dest turnBubbleDestination
			err := json.NewDecoder(r.Body).Decode(&dest)
			if want := (turnBubbleDestination{ReceiveID: "oc-topic", OriginMessageID: "om_topic", ReplyInThread: true}); dest != want || err != nil {
				t.Errorf("native message destination = %+v, %v", dest, err)
			}
			if r.URL.Query().Get("receive_id_type") != "chat_id" || r.Header.Get("Authorization") != "Bearer tenant-token" {
				t.Error("native message must use the same bot tenant identity")
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"cot_id":"ct-one","message_id":"om-bubble"}}`))
		case r.URL.Path == turnBubblePath && r.Method == http.MethodPut:
			var body appendBody
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			published <- body
			_, _ = w.Write([]byte(`{"code":0}`))
		default:
			t.Errorf("unexpected Feishu request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	b := &Bridge{client: lark.NewClient("bubble-test-app", "secret", lark.WithOpenBaseUrl(server.URL))}
	chat := &LarkChat{ChatID: "oc-topic", RootMsgID: "om_topic"}
	bubble := b.newTurnProcessBubble(chat, "session-one", "turn-one")
	if bubble == nil {
		t.Fatal("native topic bubble not configured")
	}
	bubble.locale = i18n.English
	ctx := context.Background()
	bubble.start(ctx)
	if !bubble.confirmed.Load() {
		t.Fatal("could not activate native bubble")
	}
	// All of these changes arrive before an append is due.
	bubble.lastPush = time.Now().Add(time.Hour)
	view := &agentui.ActivityView{
		TurnID: "turn-one", Status: "running",
		Tools: []agentui.ToolEvent{{ID: "read", Name: "Read", Title: "Read config", Status: "running", InputJSON: json.RawMessage(`{"token":"private-argument"}`)}},
	}
	bubble.observe(ctx, view, "", "", false)
	view.Tools[0].Status = "failed"
	view.Tools[0].Error = "private-diagnostic"
	view.Tools[0].OutputPreview = "private-output"
	bubble.observe(ctx, view, "", "", false)
	bubble.observe(ctx, view, "核对配置", "", false)
	view.Tools = append(view.Tools, agentui.ToolEvent{ID: "check", Name: "Check", Status: "completed"})
	bubble.observe(ctx, view, "核对配置", "", false)
	bubble.observe(ctx, view, "复核结果", "", false)
	view.Tools = append(view.Tools, agentui.ToolEvent{ID: "verify", Name: "Verify", Status: "completed"})
	bubble.observe(ctx, view, "复核结果", "", false)
	view.Tools = append(view.Tools, agentui.ToolEvent{ID: "report", Name: "Report", Status: "completed"})
	bubble.observe(ctx, view, "复核结果", "Checking the report", false)
	bubble.finish(ctx, view, "done", false)
	close(published)
	var kinds []string
	var processingOrder []string
	var lastTimestamp int64
	var payload strings.Builder
	for batch := range published {
		if batch.COTID != "ct-one" || batch.MessageID != "om-bubble" {
			t.Fatalf("append used wrong bubble: %+v", batch.turnBubbleIDs)
		}
		for _, event := range batch.Events {
			if event.Timestamp <= lastTimestamp {
				t.Fatalf("event %s timestamp %d is out of order after %d", event.Type, event.Timestamp, lastTimestamp)
			}
			lastTimestamp = event.Timestamp
			kinds = append(kinds, event.Type)
			payload.WriteString(event.Content)
			var fields map[string]string
			if err := json.Unmarshal([]byte(event.Content), &fields); err != nil {
				t.Fatal(err)
			}
			switch event.Type {
			case "REASONING_MESSAGE_CONTENT":
				processingOrder = append(processingOrder, fields["delta"])
			case "TOOL_CALL_START":
				if parent, present := fields["parentMessageId"]; present {
					t.Fatalf("independent tool node %q has parent %q", fields["toolCallId"], parent)
				}
				processingOrder = append(processingOrder, fields["toolCallId"])
			}
		}
	}
	if want := []string{"read", "核对配置", "check", "复核结果", "verify", "Checking the report", "report"}; !reflect.DeepEqual(processingOrder, want) {
		t.Fatalf("native processing order = %v, want %v", processingOrder, want)
	}
	want := []string{"RUN_STARTED", "REASONING_START", "TOOL_CALL_START", "TOOL_CALL_END", "TOOL_CALL_RESULT"}
	for range 3 {
		want = append(want, "REASONING_MESSAGE_START", "REASONING_MESSAGE_CONTENT", "REASONING_MESSAGE_END", "TOOL_CALL_START", "TOOL_CALL_END", "TOOL_CALL_RESULT")
	}
	want = append(want, "REASONING_END", "RUN_FINISHED")
	if !reflect.DeepEqual(kinds, want) {
		t.Fatalf("native events = %v, want %v", kinds, want)
	}
	got := payload.String()
	if !strings.Contains(got, "Read config") || !strings.Contains(got, "Failed") || strings.Contains(got, "private-") {
		t.Fatalf("incorrect native event payload: %s", got)
	}
}

func TestTurnProcessBubbleFallsBackOnRejectedAppend(t *testing.T) {
	closed := make(chan bool, 1)
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal":
			_, _ = w.Write([]byte(`{"code":0,"tenant_access_token":"tenant-token","expire":7200}`))
		case r.URL.Path == turnBubblePath && r.Method == http.MethodPost:
			_, _ = w.Write([]byte(`{"code":0,"data":{"cot_id":"ct-one","message_id":"om-bubble"}}`))
		case r.URL.Path == turnBubblePath && r.Method == http.MethodPut:
			var body struct {
				Events []turnBubbleEvent `json:"events"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			for _, event := range body.Events {
				if event.Type == "REASONING_MESSAGE_CONTENT" || strings.Contains(event.Content, "parentMessageId") {
					t.Errorf("hidden thinking in event %+v", event)
				}
				if event.Type == "REASONING_END" && !strings.Contains(event.Content, `"messageId":"turn-reasoning-0"`) {
					t.Errorf("reasoning end refers to a hidden node: %s", event.Content)
				}
			}
			requests++
			if requests == 1 {
				_, _ = w.Write([]byte(`{"code":0}`))
			} else {
				_, _ = w.Write([]byte(`{"code":230001,"msg":"rejected"}`))
			}
		case r.URL.Path == turnBubblePath+"/complete/ct-one" && r.Method == http.MethodPost:
			closed <- r.URL.Query().Get("reason") == "error" && r.URL.Query().Get("message_id") == "om-bubble"
			_, _ = w.Write([]byte(`{"code":0}`))
		default:
			t.Errorf("unexpected Feishu request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	b := &Bridge{client: lark.NewClient("bubble-reject-test-app", "secret", lark.WithOpenBaseUrl(server.URL))}
	bubble := b.newTurnProcessBubble(&LarkChat{ChatID: "oc-topic", RootMsgID: "om_topic"}, "session", "turn")
	if bubble == nil {
		t.Fatal("native topic bubble not configured")
	}
	view := &agentui.ActivityView{TurnID: "turn", Status: "running", CurrentStep: "provider progress", Tools: []agentui.ToolEvent{{ID: "read", Name: "Read", Status: "running"}}}
	ctx := context.Background()
	bubble.observe(ctx, view, view.CurrentStep, "provider narration", true)
	if !bubble.confirmed.Load() || bubble.pendingThinking != "" {
		t.Fatal("successful tool-only bubble should respect hidden thinking")
	}
	meta := toolActivityCardMeta{
		Status: "running", AgentType: "codex", EffectiveModel: "gpt", Activity: view, ProcessInBubble: bubble.confirmed.Load(),
	}
	native := renderToolActivityCard(meta, "")
	if !strings.Contains(native, cardKitExecutionSummaryID) || strings.Contains(native, "provider progress") ||
		strings.Contains(native, "Read") || strings.Contains(native, "sidebar-semi") {
		t.Fatal("native mode should keep the main card summary and move process details to the bubble")
	}

	view.Tools[0].Status = "completed"
	bubble.lastPush = time.Now().Add(time.Hour)
	view.Tools = append(view.Tools, agentui.ToolEvent{ID: "write", Name: "Write", Status: "completed"})
	bubble.observe(ctx, view, "queued thinking", "queued narration", false)
	bubble.finish(ctx, view, "done", true)
	bubble.observe(ctx, view, view.CurrentStep, "", true)
	meta.ProcessInBubble = bubble.confirmed.Load()
	if meta.ProcessInBubble || !strings.Contains(renderToolActivityCard(meta, ""), "Read") || !bubble.stopped {
		t.Fatal("a failed native update must restore inline details and stop retrying on the same turn")
	}
	select {
	case matched := <-closed:
		if !matched {
			t.Fatal("fallback did not settle the correct native message")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("fallback did not settle the partially published bubble")
	}
}
