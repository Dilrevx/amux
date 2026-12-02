package codex

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/amuxos/amux/internal/agentstream"
	providerjsonrpc "github.com/amuxos/amux/internal/provider/jsonrpc"
	"github.com/amuxos/amux/internal/session"
)

// Exercise the session preempt path with an app-server that forgot its first
// turn. A delayed completion for that turn arrives during the second turn.
func TestPreemptAfterProviderReportsNoActiveTurn(t *testing.T) {
	t.Parallel()
	const script = `#!/usr/bin/env python3
import json, os, sys

turn = 0
def notify(method, params):
    print(json.dumps({"method":method, "params":params}), flush=True)

for line in sys.stdin:
    msg = json.loads(line)
    if "id" not in msg:
        continue
    method, result = msg.get("method"), {}
    if method == "initialize":
        result = {"userAgent":"fake"}
    elif method == "thread/start":
        result = {"thread":{"id":"thread"}}
    elif method == "turn/interrupt":
        assert msg["params"] == {"turnId":"u1","threadId":"thread"}
        print(json.dumps({"id":msg["id"], "error":{"code":-32600,"message":"no active turn to interrupt"}}), flush=True)
        continue
    elif method == "turn/start":
        turn += 1
        result = {"turn":{"id":"u%d" % turn}}
        notify("turn/started", {"threadId":"thread","turn":result["turn"]})
        with open(os.environ["CAPTURE"], "a") as capture:
            capture.write(str(turn) + "\n")
    print(json.dumps({"id":msg["id"], "result":result}), flush=True)
    if method == "turn/start" and turn == 2:
        for turn_id in ("u1", "u2"):
            notify("turn/completed", {"threadId":"thread","turn":{"id":turn_id,"status":"completed"}})
`
	capture := filepath.Join(t.TempDir(), "starts")
	proc, _, err := startTestProc(t, StartOptions{
		Cwd: t.TempDir(), CodexExecutable: writeFakeCodex(t, script),
		Env: []string{"CAPTURE=" + capture},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proc.Close()

	sess := &session.Session{ID: "interrupt-test", Name: "interrupt-test"}
	finished := make(chan agentstream.Event, 8)
	sess.SetEventTap(func(e agentstream.Event) bool {
		if _, ok := e.Body.(agentstream.TurnFinished); ok {
			finished <- e
		}
		return false
	})
	sess.SetProc(proc)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, err := sess.SubmitPreemptInputWait(ctx, "lark", session.TextUserInput("first"), false)
	if err != nil {
		t.Fatal(err)
	}
	next, err := sess.SubmitPreemptInputWait(ctx, "lark", session.TextUserInput("next"), true)
	if err != nil {
		t.Fatalf("preempt rejected the next input: %v", err)
	}
	for _, want := range []struct {
		id      string
		outcome agentstream.Outcome
	}{{first.TurnID, agentstream.OutcomeInterrupted}, {next.TurnID, agentstream.OutcomeSuccess}} {
		select {
		case e := <-finished:
			if e.Turn.ID != want.id || e.Body.(agentstream.TurnFinished).Terminal.Outcome != want.outcome {
				t.Fatalf("unexpected terminal for %s: %+v", want.id, e)
			}
		case <-ctx.Done():
			t.Fatalf("missing %s terminal for %s", want.outcome, want.id)
		}
	}
	if starts, err := os.ReadFile(capture); err != nil || string(starts) != "1\n2\n" {
		t.Fatalf("native starts = %q, err = %v", starts, err)
	}
}

func TestNoActiveTurnInterruptRequiresExplicitProviderError(t *testing.T) {
	const message = "no active turn to interrupt"
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{&providerjsonrpc.Error{Code: -32600, Message: message}, true},
		{&providerjsonrpc.Error{Code: -32600, Message: "invalid turn id"}, false},
		{&providerjsonrpc.Error{Code: -32603, Message: message}, false},
		{errors.New(message), false},
		{context.DeadlineExceeded, false},
	} {
		if got := isNoActiveTurnInterrupt(tc.err); got != tc.want {
			t.Errorf("isNoActiveTurnInterrupt(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestIdleInterruptRechecksTargetAfterRPC(t *testing.T) {
	for _, tc := range []struct {
		name            string
		active          string
		thread          string
		generation      uint64
		pending         *turnStartAttempt
		alreadyTerminal bool
	}{
		{name: "different native thread", active: "old", thread: "other", generation: 1},
		{name: "different active turn", active: "new", thread: "thread", generation: 1},
		{name: "new start generation", active: "old", thread: "thread", generation: 2},
		{name: "start in flight", active: "old", thread: "thread", generation: 1, pending: &turnStartAttempt{}},
		{name: "terminal already won", active: "new", thread: "thread", generation: 2, alreadyTerminal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Proc{threadID: tc.thread, turnID: tc.active, turnStartGeneration: tc.generation, pendingTurnStart: tc.pending}
			if tc.alreadyTerminal {
				p.markTerminalTurnLocked("old")
			}
			if handled := p.reconcileIdleInterrupt("thread", "old", 1); handled != tc.alreadyTerminal || p.turnID != tc.active {
				t.Fatalf("handled = %v, active turn = %q", handled, p.turnID)
			}
		})
	}
}
