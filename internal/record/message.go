package record

import "sync"

// Provides an interface to record message data. Attempt to write or modify the
// same message concurrently will result in [ErrConflict].
type Message struct {
	headers MessageHeaders
	chunkSize int

	mutex sync.Mutex
	writer *MessageWriter
	session *RecordSession
	conversation *Conversation

	empty bool
}

// Get headers associated with the message.
func (f *Message) Headers() MessageHeaders {
	return f.headers
}

// Returns true if the message was already recorded.
func (f *Message) IsRecorded() bool {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	return !f.empty
}

// Writes data to be recorded as part of the message. If the internal writer is
// not open, [Message.Write] will open it automatically.
// Can return [ErrMessageIsFinalized] when attempting to start writing after the
// message was already closed but the previous recorded message data was not deleted.
func (f *Message) Write(buf []byte) (int, error) {
	if success := f.mutex.TryLock(); !success {
		return 0, ErrConflict
	}

	defer f.mutex.Unlock()

	if f.writer == nil {
		if !f.empty {
			return 0, ErrMessageIsFinalized
		}

		f.writer = NewMessageWriter(
			&recordSessionMessageWriterOutput{session: f.session},
			f.headers,
			f.chunkSize,
		)

		f.empty = false
	}

	return f.writer.Write(buf)
}

// Flushes the buffered data into the database
func (f *Message) Flush() error {
	if success := f.mutex.TryLock(); !success {
		return ErrConflict
	}

	defer f.mutex.Unlock()

	if f.writer != nil {
		return f.writer.Flush()
	}

	return nil
}

// Closes the writer and finalizes the message. This method must be called before
// starting a new message or finalizing the conversation.
func (f *Message) Close() error {
	err := f.closeImpl()
	f.conversation.unsetCurrentMessage(f)

	return err
}

func (f *Message) closeImpl() error {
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

// Closes the internal writer and deletes the previously written message. After
// this, the message can be either closed or written all over again.
func (f *Message) Clear() error {
	if success := f.mutex.TryLock(); !success {
		return ErrConflict
	}

	defer f.mutex.Unlock()

	if f.writer != nil {
		_ = f.writer.Close()
		f.writer = nil
	}

	err := f.session.deleteMessage(f.headers.ConversationID, f.headers.MsgID)
	if err != nil {
		return err
	}

	f.empty = true

	return nil
}
