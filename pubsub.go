package redis

import (
	"context"
	"sync"
)

// ReceiveMessage returns a message from the Pub/Sub subscription.
func (c *PubSub) ReceiveMessage(ctx context.Context) (*Message, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case msg, ok := <-c.ch:
			if !ok {
				return nil, errClosed
			}
			return msg, nil
		}
	}
}

// reconnect attempts to re-establish the connection.
func (c *PubSub) reconnect(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		// Perform reconnection logic here
		return nil
	}
}