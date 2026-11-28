package kvstore

import (
	"context"
	"encoding/json"

	"github.com/ivknv/netpb/pkg/client/record"
	"github.com/ivknv/netpb/pkg/types"
)

// RecordingKVStoreService is an implementation of [KVStoreService] that
// intercepts methods calls and records them using the netpb record client.
type RecordingKVStoreService struct {
	store KVStoreService

	clientPeer types.PeerName
	serverPeer types.PeerName

	client     record.RecordClient
	sessionKey types.RecordSessionKey
}

func NewRecordingKVStoreService(
	store KVStoreService,
	clientPeer types.PeerName,
	serverPeer types.PeerName,
	client record.RecordClient,
	sessionKey types.RecordSessionKey,
) *RecordingKVStoreService {
	return &RecordingKVStoreService{
		store:      store,
		clientPeer: clientPeer,
		serverPeer: serverPeer,
		client:     client,
		sessionKey: sessionKey,
	}
}

func (s *RecordingKVStoreService) GetValue(key string) (string, error) {
	convID, err := s.client.StartNewConversation(context.Background(), s.sessionKey)
	if err != nil {
		return "", err
	}

	req, err := json.Marshal([]string{"GET", key})
	if err != nil {
		return "", err
	}

	if err := s.recordReq(convID, req); err != nil {
		return "", err
	}

	v, kvErr := s.store.GetValue(key)

	status := "ok"
	if kvErr != nil {
		status = "error"
	}

	resp, err := json.Marshal([]string{status, v})
	if err != nil {
		return "", err
	}
	if err := s.recordResp(convID, resp); err != nil {
		return "", err
	}

	return v, kvErr
}

func (s *RecordingKVStoreService) SetValue(key, value string) error {
	convID, err := s.client.StartNewConversation(context.Background(), s.sessionKey)
	if err != nil {
		return err
	}

	req, err := json.Marshal([]string{"SET", key, value})
	if err != nil {
		return err
	}
	if err := s.recordReq(convID, req); err != nil {
		return err
	}

	kvErr := s.store.SetValue(key, value)
	status := "ok"
	if kvErr != nil {
		status = "error"
	}

	resp, err := json.Marshal([]string{status})
	if err != nil {
		return err
	}
	if err := s.recordResp(convID, resp); err != nil {
		return err
	}

	return kvErr
}

func (s *RecordingKVStoreService) DeleteValue(key string) error {
	convID, err := s.client.StartNewConversation(context.Background(), s.sessionKey)
	if err != nil {
		return err
	}

	req, err := json.Marshal([]string{"DELETE", key})
	if err != nil {
		return err
	}
	if err := s.recordReq(convID, req); err != nil {
		return err
	}

	kvErr := s.store.DeleteValue(key)
	status := "ok"
	if kvErr != nil {
		status = "error"
	}

	resp, err := json.Marshal([]string{status})
	if err != nil {
		return err
	}

	if err := s.recordResp(convID, resp); err != nil {
		return err
	}

	return kvErr
}

func (s *RecordingKVStoreService) recordReq(convID types.ConversationID, req []byte) error {
	slot := types.Slot(0)
	reqParams := record.RecordMessageParams{
		Sender:            types.Sender(s.clientPeer),
		Receiver:          types.Receiver(s.serverPeer),
		EndOfStream:       false,
		EndOfConversation: false,
	}
	reqMsgRecorder, err := s.client.RecordMessage(context.Background(), s.sessionKey, convID, slot, reqParams)
	if err != nil {
		return err
	}
	defer func() { _ = reqMsgRecorder.Close() }()

	_, err = reqMsgRecorder.Write([]byte(req))
	if err != nil {
		return err
	}

	return reqMsgRecorder.Close()
}

func (s *RecordingKVStoreService) recordResp(convID types.ConversationID, resp []byte) error {
	slot := types.Slot(0)
	respParams := record.RecordMessageParams{
		Sender:            types.Sender(s.serverPeer),
		Receiver:          types.Receiver(s.clientPeer),
		EndOfStream:       true,
		EndOfConversation: true,
	}
	respMsgRecorder, err := s.client.RecordMessage(context.Background(), s.sessionKey, convID, slot, respParams)
	if err != nil {
		return err
	}
	defer func() { _ = respMsgRecorder.Close() }()

	_, err = respMsgRecorder.Write([]byte(resp))
	if err != nil {
		return err
	}

	return respMsgRecorder.Close()
}
