package hub

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/amuxos/amux/internal/executionauth"
	"github.com/amuxos/amux/internal/feishumsg"
	"github.com/amuxos/amux/internal/principal"
	"github.com/amuxos/amux/internal/schedule"
	pb "github.com/amuxos/amux/internal/transport/pbgen"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type feishuMessageSender interface {
	ProfileName() string
	AgentMessageBotID() string
	HasAgentMessageBinding(targetID, sessionName string) (bool, error)
	SendAgentMessage(context.Context, string, string, feishumsg.Message) (feishumsg.Result, error)
	SendScheduledAgentMessage(context.Context, string, string, feishumsg.Message) (feishumsg.Result, error)
}

func (s *hubServer) SendFeishuMessage(ctx context.Context, req *pb.SendFeishuMessageRequest) (*pb.SendFeishuMessageResponse, error) {
	msg := feishumsg.Message{ReceiveID: req.GetReceiveId(), ReceiveIDType: req.GetReceiveIdType(), ReplyToMessageID: req.GetReplyToMessageId(), ReplyInThread: req.GetReplyInThread(), Text: req.GetText(), Format: req.GetFormat(), UUID: req.GetUuid()}
	if err := msg.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if msg.UUID == "" {
		msg.UUID = uuid.NewString()
	}
	targets := s.currentTargets()
	targetID, session := sessionByID(targets, strings.TrimSpace(req.GetSessionId()))
	if session == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.PermissionDenied, feishumsg.Copy("session"))
	}
	actor, err := authenticatedActor(ctx, s.principals)
	if err != nil {
		return nil, err
	}
	decision := executionauth.New(nil).CallerSessionAccess(actor, executionauth.SessionFacts{ID: session.Id, TargetID: targetID, Name: session.Name, LaunchID: session.LaunchId}, sessionFactsFromTargets(targets))
	if !decision.Allowed {
		return nil, status.Error(codes.PermissionDenied, feishumsg.Copy("session"))
	}
	if scheduleID := schedule.FeishuLaunchScheduleID(actor.Subject); scheduleID != 0 {
		return s.sendScheduledFeishuMessage(ctx, targetID, session, scheduleID, msg)
	}
	var sender feishuMessageSender
	for _, candidate := range s.feishuMessageSenders {
		bound, err := candidate.HasAgentMessageBinding(targetID, session.Name)
		if err != nil {
			return nil, status.Error(codes.Unavailable, feishumsg.Copy("lookup", err))
		}
		if !bound {
			continue
		}
		if sender != nil {
			return nil, status.Error(codes.FailedPrecondition, feishumsg.Copy("ambiguous"))
		}
		sender = candidate
	}
	if sender == nil {
		return nil, status.Error(codes.FailedPrecondition, feishumsg.Copy("unbound"))
	}
	if msg.ReceiveIDType == feishumsg.Self {
		if s.hub == nil {
			return nil, status.Error(codes.Unavailable, feishumsg.Copy("personal_unavailable"))
		}
		result, err := routeUnary[feishumsg.PersonalRequest, feishumsg.PersonalResult](s, ctx, targetID, feishumsg.PersonalRoute, &feishumsg.PersonalRequest{
			SessionID: session.Id, PrincipalID: actor.ActorPrincipalID, Message: msg,
		})
		if err != nil {
			return nil, status.Error(codes.Unavailable, feishumsg.Copy("request_failed", msg.UUID, err))
		}
		return &pb.SendFeishuMessageResponse{MessageId: result.MessageID, ChatId: result.ChatID, ThreadId: result.ThreadID, BotProfile: result.BotProfile, Uuid: msg.UUID}, nil
	}
	result, err := sender.SendAgentMessage(ctx, targetID, session.Name, msg)
	if err != nil {
		return nil, status.Error(codes.Unavailable, feishumsg.Copy("request_failed", msg.UUID, err))
	}
	return &pb.SendFeishuMessageResponse{MessageId: result.MessageID, ChatId: result.ChatID, ThreadId: result.ThreadID, BotProfile: sender.ProfileName(), Uuid: msg.UUID}, nil
}

func (s *hubServer) scheduledFeishuBotID(scheduleID int64) (string, error) {
	if s.schedule == nil || s.principals == nil || scheduleID <= 0 {
		return "", nil
	}
	visibility, err := s.schedule.Visibility(scheduleID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	creator := visibility.Creator
	if creator.BotID == "" || (creator.OriginRootMsgID == "" && creator.OriginChatID == "") {
		return "", nil
	}
	identity, err := s.principals.ResolveAlias(principal.ProviderFeishu, creator.BotID, creator.OpenID)
	if err != nil || identity.ID != creator.PrincipalID || identity.Kind != principal.KindHuman || identity.Status != principal.StatusActive {
		return "", nil
	}
	return creator.BotID, nil
}

func (s *hubServer) sendScheduledFeishuMessage(ctx context.Context, targetID string, session *pb.Session, scheduleID int64, msg feishumsg.Message) (*pb.SendFeishuMessageResponse, error) {
	if msg.ReceiveIDType == feishumsg.Self {
		return nil, status.Error(codes.InvalidArgument, feishumsg.Copy("group_only"))
	}
	if session.GetState() == "archived" {
		return nil, status.Error(codes.PermissionDenied, feishumsg.Copy("session"))
	}
	botID, err := s.scheduledFeishuBotID(scheduleID)
	if err != nil {
		return nil, status.Error(codes.Unavailable, feishumsg.Copy("lookup", err))
	}
	if botID == "" {
		return nil, status.Error(codes.FailedPrecondition, feishumsg.Copy("unbound"))
	}
	var sender feishuMessageSender
	for _, candidate := range s.feishuMessageSenders {
		if candidate.AgentMessageBotID() == botID {
			if sender != nil {
				return nil, status.Error(codes.FailedPrecondition, feishumsg.Copy("ambiguous"))
			}
			sender = candidate
		}
	}
	if sender == nil {
		return nil, status.Error(codes.FailedPrecondition, feishumsg.Copy("unbound"))
	}
	result, err := sender.SendScheduledAgentMessage(ctx, targetID, session.Name, msg)
	if err != nil {
		return nil, status.Error(codes.Unavailable, feishumsg.Copy("request_failed", msg.UUID, err))
	}
	return &pb.SendFeishuMessageResponse{MessageId: result.MessageID, ChatId: result.ChatID, ThreadId: result.ThreadID, BotProfile: sender.ProfileName(), Uuid: msg.UUID}, nil
}
