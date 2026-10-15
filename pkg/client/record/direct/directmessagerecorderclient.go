package direct

import (
	"context"
	"errors"

	"github.com/ivknv/netpb/pkg/record"
	"github.com/ivknv/netpb/pkg/sessionstore"
	"github.com/ivknv/netpb/pkg/types"
)

type DirectMessageRecorderClient struct {
	ctx               context.Context
	closed            bool
	sessionKey        types.RecordSessionKey
	conversationID    types.ConversationID
	slot              types.Slot
	sender            types.Sender
	receiver          types.Receiver
	endOfStream       bool
	endOfConversation bool

	sessionStore *sessionstore.SessionStore
	writer       *record.MessageWriter
	stream       *record.RecordedStream
	conversation *record.RecordedConversation
}

func (c *DirectMessageRecorderClient) Write(buf []byte) (int, error) {
	if c.closed {
		return 0, errors.New("attempt to write to a closed writer")
	}

	return c.writer.Write(buf)
}

func (c *DirectMessageRecorderClient) Close() error {
	if c.closed {
		return nil
	}

	if c.writer != nil {
		if err := c.writer.Close(); err != nil {
			return err
		}

		if c.endOfStream {
			if err := c.stream.Finalize(); err != nil {
				return err
			}
		}

		if c.endOfConversation {
			if err := c.conversation.Finalize(); err != nil {
				return err
			}
		}

		c.writer = nil
		c.stream = nil
		c.conversation = nil
	}

	c.closed = true
	return nil
}

func (c *DirectMessageRecorderClient) start() error {
	session := c.sessionStore.GetRecordSession(c.sessionKey)
	if session == nil {
		return record.ErrRecordSessionNotFound
	}

	c.conversation = session.GetConversation(c.conversationID)
	if c.conversation == nil {
		return record.ErrRecordConversationNotFound
	}

	stream := c.conversation.GetStream(c.slot)
	if stream == nil {
		stream, err := c.conversation.StartNewStream(c.slot)
		if err != nil {
			return err
		}

		c.stream = stream
	} else {
		c.stream = stream
	}

	writer, err := c.stream.StartNewMessage(
		c.ctx,
		c.sender,
		c.receiver,
		c.endOfStream,
		c.endOfConversation,
	)

	if err != nil {
		return err
	}

	c.writer = writer
	return nil
}
