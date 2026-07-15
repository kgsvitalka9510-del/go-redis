package redis

import (
    "context"
    "sync"
)

// PubSub represents a client to Redis Pub/Sub.
type PubSub struct {
    mu              sync.Mutex
    channels        []string
    channel         chan *Message
    conn            *connection
    closed          bool
    exit            chan struct{}
    wg              sync.WaitGroup
}

// ReceiveMessage receives a message from the subscription.
// It respects context cancellation.
func (ps *PubSub) ReceiveMessage(ctx context.Context) (*Message, error) {
    for {
        select {
        case <-ctx.Done():
            return nil, ctx.Err()
        case msg, ok := <-ps.channel:
            if !ok {
                return nil, ErrClosed
            }
            return msg, nil
        }
    }
}

// Close closes the subscription.
func (ps *PubSub) Close() error {
    ps.mu.Lock()
    defer ps.mu.Unlock()

    if ps.closed {
        return nil
    }

    ps.closed = true
    close(ps.exit)

    // Close underlying connection first to unblock any pending reads
    if ps.conn != nil {
        ps.conn.Close()
    }

    // Wait for goroutines to finish
    ps.wg.Wait()

    return nil
}
