package kvstore

import (
	"context"
	"errors"
	"io"
	"time"

	"encoding/json"

	"github.com/ivknv/netpb/pkg/client/replay"
	"github.com/ivknv/netpb/pkg/types"
)

// ReplayingKVStoreService is an implementation of [KVStoreService] that
// forwards method calls to the netpb replay server and replays the response.
type ReplayingKVStoreService struct {
	agentRole  types.AgentRole
	serverRole types.ServerRole

	client     replay.ReplayClient
	sessionKey types.ReplaySessionKey
}

func NewReplayingKVStoreService(
	agentRole types.AgentRole,
	serverRole types.ServerRole,
	client replay.ReplayClient,
	sessionKey types.ReplaySessionKey,
) *ReplayingKVStoreService {
	return &ReplayingKVStoreService{
		agentRole:  agentRole,
		serverRole: serverRole,
		client:     client,
		sessionKey: sessionKey,
	}
}

func (s *ReplayingKVStoreService) GetValue(key string) (string, error) {
	convID, err := s.client.ReplayConversation(context.Background(), s.sessionKey, s.agentRole, s.serverRole)
	if err != nil {
		return "", err
	}

	if err := s.writeReq(convID, []string{"GET", key}); err != nil {
		return "", err
	}

	resp, err := s.readResp(convID)
	if err != nil {
		return "", err
	}

	status, v := resp[0], resp[1]

	if status != "ok" {
		return v, errors.New("GetValue failed")
	}

	return v, nil
}

func (s *ReplayingKVStoreService) SetValue(key, value string) error {
	convID, err := s.client.ReplayConversation(context.Background(), s.sessionKey, s.agentRole, s.serverRole)
	if err != nil {
		return err
	}

	if err := s.writeReq(convID, []string{"SET", key, value}); err != nil {
		return err
	}

	resp, err := s.readResp(convID)
	if err != nil {
		return err
	}

	status := resp[0]
	if status != "ok" {
		return errors.New("SetValue failed")
	}

	return nil
}

func (s *ReplayingKVStoreService) DeleteValue(key string) error {
	convID, err := s.client.ReplayConversation(context.Background(), s.sessionKey, s.agentRole, s.serverRole)
	if err != nil {
		return err
	}

	if err := s.writeReq(convID, []string{"DELETE", key}); err != nil {
		return err
	}

	resp, err := s.readResp(convID)
	if err != nil {
		return err
	}

	status := resp[0]
	if status != "ok" {
		return errors.New("DeleteValue failed")
	}

	return nil
}

func (s *ReplayingKVStoreService) writeReq(convID types.ConversationReplayID, req []string) error {
	reqStr, err := json.Marshal(req)
	if err != nil {
		return err
	}

	slot := types.Slot(0)
	queryDelay := 50 * time.Millisecond
	reqParams := replay.WriteMessageParams{
		EndOfStream:       false,
		EndOfConversation: false,
		QueryDelay:        &queryDelay,
	}
	writer, err := s.client.WriteMessage(context.Background(), s.sessionKey, convID, slot, reqParams)
	if err != nil {
		return err
	}
	defer func() { _ = writer.Close() }()

	if _, err = writer.Write(reqStr); err != nil {
		return err
	}

	return writer.Close()
}

func (s *ReplayingKVStoreService) readResp(convID types.ConversationReplayID) ([]string, error) {
	slot := types.Slot(0)
	queryDelay := 50 * time.Millisecond
	reader, err := s.client.ReadMessage(context.Background(), s.sessionKey, convID, slot, &queryDelay)
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()

	buf, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}

	result := []string{}
	if err := json.Unmarshal(buf, &result); err != nil {
		return nil, err
	}

	return result, reader.Close()
}
