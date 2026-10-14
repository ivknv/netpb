package sessionstore

import (
	"sync"

	"github.com/ivknv/netpb/internal/record"
	"github.com/ivknv/netpb/internal/replay"
	"github.com/ivknv/netpb/pkg/types"
)

// SessionStore is a container for record and replay sessions. It's safe for
// concurrent use.
type SessionStore struct {
	replayMutex    sync.Mutex
	replaySessions map[types.ReplaySessionKey]*replay.ReplaySession

	recordMutex    sync.Mutex
	recordSessions map[types.RecordSessionKey]*record.RecordSession
}

// NewSessionStore creates a new session store instance.
func NewSessionStore() *SessionStore {
	return &SessionStore{
		replaySessions: make(map[types.ReplaySessionKey]*replay.ReplaySession),
		recordSessions: make(map[types.RecordSessionKey]*record.RecordSession),
	}
}

// CloseReplay closes all replay sessions. Returns the first error if any occur.
func (s *SessionStore) CloseReplay() error {
	s.replayMutex.Lock()
	defer s.replayMutex.Unlock()

	var firstErr error
	for sessionID, session := range s.replaySessions {
		if session != nil {
			err := session.Close()
			if firstErr == nil && err != nil {
				firstErr = err
			}
		}

		delete(s.replaySessions, sessionID)
	}
	return firstErr
}

// CloseRecord closes all record sessions. Returns the first error if any occur.
func (s *SessionStore) CloseRecord() error {
	s.recordMutex.Lock()
	defer s.recordMutex.Unlock()

	var firstErr error
	for sessionID, session := range s.recordSessions {
		if session != nil {
			err := session.Close()
			if firstErr == nil && err != nil {
				firstErr = err
			}
		}

		delete(s.recordSessions, sessionID)
	}

	return firstErr
}

// Close closes all sessions. Returns the first error if any occur.
func (s *SessionStore) Close() error {
	firstErr := s.CloseReplay()

	if err := s.CloseRecord(); err != nil && firstErr == nil {
		firstErr = err
	}

	return firstErr
}

// ReserveReplaySessionKey reserves the specified replay session key in the
// store. Returns true if operation succeeded, false otherwise (already in use).
func (s *SessionStore) ReserveReplaySessionKey(key types.ReplaySessionKey) bool {
	s.replayMutex.Lock()
	defer s.replayMutex.Unlock()

	if _, ok := s.replaySessions[key]; ok {
		return false
	}

	s.replaySessions[key] = nil
	return true
}

// ReserveRecordSessionKey reserves the specified record session key in the
// store. Returns true if operation succeeded, false otherwise (already in use).
func (s *SessionStore) ReserveRecordSessionKey(key types.RecordSessionKey) bool {
	s.recordMutex.Lock()
	defer s.recordMutex.Unlock()

	if _, ok := s.recordSessions[key]; ok {
		return false
	}

	s.recordSessions[key] = nil
	return true
}

// ReleaseReplaySessionKey deletes the previously reserved replay session key,
// unless there's a session associated with it. Returns true on success, false
// otherwise.
func (s *SessionStore) ReleaseReplaySessionKey(key types.ReplaySessionKey) bool {
	s.replayMutex.Lock()
	defer s.replayMutex.Unlock()

	if session, ok := s.replaySessions[key]; ok && session == nil {
		delete(s.replaySessions, key)
		return true
	}

	return false
}

// ReleaseRecordSessionKey deletes the previously reserved record session key,
// unless there's a session associated with it. Returns true on success, false
// otherwise.
func (s *SessionStore) ReleaseRecordSessionKey(key types.RecordSessionKey) bool {
	s.recordMutex.Lock()
	defer s.recordMutex.Unlock()

	if session, ok := s.recordSessions[key]; ok && session == nil {
		delete(s.recordSessions, key)
		return true
	}

	return false
}

// AddReplaySession adds a replay session to the store with the specified key,
// unless the key is already in use. Returns true on success, false otherwise.
func (s *SessionStore) AddReplaySession(key types.ReplaySessionKey, session *replay.ReplaySession) bool {
	s.replayMutex.Lock()
	defer s.replayMutex.Unlock()

	existing := s.replaySessions[key]
	if existing == nil {
		s.replaySessions[key] = session
		return true
	}

	return false
}

// AddRecordSession adds a record session to the store with the specified key,
// unless the key is already in use. Returns true on success, false otherwise.
func (s *SessionStore) AddRecordSession(key types.RecordSessionKey, session *record.RecordSession) bool {
	s.recordMutex.Lock()
	defer s.recordMutex.Unlock()

	existing := s.recordSessions[key]
	if existing == nil {
		s.recordSessions[key] = session
		return true
	}

	return false
}

// GetReplaySession returns the replay session associated with the key. If
// there is no associated session, returns nil.
func (s *SessionStore) GetReplaySession(key types.ReplaySessionKey) *replay.ReplaySession {
	s.replayMutex.Lock()
	defer s.replayMutex.Unlock()

	return s.replaySessions[key]
}

// GetRecordSession returns the record session associated with the key. If
// there is no associated session, returns nil.
func (s *SessionStore) GetRecordSession(key types.RecordSessionKey) *record.RecordSession {
	s.recordMutex.Lock()
	defer s.recordMutex.Unlock()

	return s.recordSessions[key]
}

// DeleteReplaySession deletes the key and the associated replay session from
// the store. Returns true on success, false otherwise.
func (s *SessionStore) DeleteReplaySession(key types.ReplaySessionKey) bool {
	s.replayMutex.Lock()
	defer s.replayMutex.Unlock()

	if _, ok := s.replaySessions[key]; ok {
		delete(s.replaySessions, key)
		return true
	}

	return false
}

// DeleteRecordSession deletes the key and the associated record session from
// the store. Returns true on success, false otherwise.
func (s *SessionStore) DeleteRecordSession(key types.RecordSessionKey) bool {
	s.recordMutex.Lock()
	defer s.recordMutex.Unlock()

	if _, ok := s.recordSessions[key]; ok {
		delete(s.recordSessions, key)
		return true
	}

	return false
}
