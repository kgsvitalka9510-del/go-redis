package redis

import (
    "context"
    "time"
)

// Pipeline represents a Redis pipeline.
type Pipeline struct {
    conn    *connection
    timeout time.Duration
}

// Exec executes all commands in the pipeline with context timeout.
func (p *Pipeline) Exec(ctx context.Context) ([]Cmder, error) {
    // Check context first
    select {
    case <-ctx.Done():
        return nil, ctx.Err()
    default:
    }

    // Set timeout from context
    if deadline, ok := ctx.Deadline(); ok {
        p.conn.SetDeadline(deadline)
    }

    // Execute commands
    cmds := make([]Cmder, 0)
    for _, cmd := range p.cmds {
        select {
        case <-ctx.Done():
            return nil, ctx.Err()
        default:
        }

        if err := p.writeCmd(cmd); err != nil {
            return nil, err
        }
        cmds = append(cmds, cmd)
    }

    // Read responses
    for _, cmd := range cmds {
        select {
        case <-ctx.Done():
            return nil, ctx.Err()
        default:
        }

        if err := p.readCmd(cmd); err != nil {
            return nil, err
        }
    }

    return cmds, nil
}
