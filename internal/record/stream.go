package record

import (
	"fmt"
	"sync"
)

// Provides an interface to record messages as part of the stream.
type Stream struct {
	id        int64
	label     string
	chunkSize int

	session *RecordSession

	mutex           sync.Mutex
	messages        map[int64]*Message
	currentMessage  *Message
	previousMessage *Message

	finalized bool
}

// Returns the stream ID.
func (c *Stream) ID() int64 {
	return c.id
}

// Starts recording a new message. If there's an unfinished message, will fail with
// [ErrUnfinishedMessage].
func (c *Stream) StartNewMessage(sender string, receiver string, info string) (*Message, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.finalized {
		return nil, fmt.Errorf("cannot start new message: %w", ErrStreamIsFinalized)
	}

	if c.currentMessage != nil {
		return nil, fmt.Errorf("cannot start new message: %w", ErrUnfinishedMessage)
	}

	msgID := c.session.allocateNewMsgID()

	msg := Message{
		headers: MessageHeaders{
			StreamID: c.id,
			MsgID:          msgID,
			Sender:         sender,
			Receiver:       receiver,
			Label:          c.label,
			Info:           info,
		},
		chunkSize:    c.chunkSize,
		session:      c.session,
		stream: c,
		empty:        true,
	}

	c.messages[msgID] = &msg
	c.currentMessage = &msg

	if c.previousMessage != nil {
		delete(c.messages, c.previousMessage.headers.MsgID)
		c.previousMessage = nil
	}

	return &msg, nil
}

// Closes all active messages.
func (c *Stream) Close() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	var firstErr error

	for msgID, msg := range c.messages {
		if err := msg.closeImpl(); err != nil && firstErr == nil {
			firstErr = err
		}

		delete(c.messages, msgID)
	}

	return firstErr
}

// Get the [Message] instance for the given message ID. If there is no such
// message, returns nil.
func (c *Stream) GetMessage(msgID int64) *Message {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.messages[msgID]
}

// Finalize the stream. After the stream is finalized it can no
// longer be accessed.
//
// If there's an unfinished message, will fail with [ErrUnfinishedMessage].
func (c *Stream) Finalize() error {
	return c.session.finalizeStream(c)
}

func (c *Stream) unsetCurrentMessage(msg *Message) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.currentMessage == msg {
		c.currentMessage = nil
		c.previousMessage = msg
	}
}
