package record

import "sync"

// Provides an interface to record flow data. Attempt to write or modify the
// same flow concurrently will result in [ErrConflict].
type Flow struct {
	headers FlowHeaders
	chunkSize int

	mutex sync.Mutex
	writer *FlowWriter
	session *RecordSession
	conversation *Conversation

	empty bool
}

// Get headers associated with the flow.
func (f *Flow) Headers() FlowHeaders {
	return f.headers
}

// Returns true if the flow was already recorded.
func (f *Flow) IsRecorded() bool {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	return !f.empty
}

// Writes data to be recorded as part of the flow. If the internal writer is
// not open, [Flow.Write] will open it automatically.
// Can return [ErrFlowIsFinalized] when attempting to start writing after the
// flow was already closed but the previous recorded flow data was not deleted.
func (f *Flow) Write(buf []byte) (int, error) {
	if success := f.mutex.TryLock(); !success {
		return 0, ErrConflict
	}

	defer f.mutex.Unlock()

	if f.writer == nil {
		if !f.empty {
			return 0, ErrFlowIsFinalized
		}

		f.writer = NewFlowWriter(
			&recordSessionFlowWriterOutput{session: f.session},
			f.headers,
			f.chunkSize,
		)

		f.empty = false
	}

	return f.writer.Write(buf)
}

// Flushes the buffered data into the database
func (f *Flow) Flush() error {
	if success := f.mutex.TryLock(); !success {
		return ErrConflict
	}

	defer f.mutex.Unlock()

	if f.writer != nil {
		return f.writer.Flush()
	}

	return nil
}

// Closes the writer and finalizes the flow. This method must be called before
// starting a new flow or finalizing the conversation.
func (f *Flow) Close() error {
	err := f.closeImpl()
	f.conversation.unsetCurrentFlow(f)

	return err
}

func (f *Flow) closeImpl() error {
	if success := f.mutex.TryLock(); !success {
		return ErrConflict
	}

	defer f.mutex.Unlock()

	var err error
	if f.writer != nil {
		err = f.writer.Close()
		f.writer = nil
	}

	return err
}

// Closes the internal writer and deletes the previously written flow. After
// this, the flow can be either closed or written all over again.
func (f *Flow) Clear() error {
	if success := f.mutex.TryLock(); !success {
		return ErrConflict
	}

	defer f.mutex.Unlock()

	if f.writer != nil {
		_ = f.writer.Close()
		f.writer = nil
	}

	err := f.session.deleteFlow(f.headers.ConversationID, f.headers.FlowID)
	if err != nil {
		return err
	}

	f.empty = true

	return nil
}
