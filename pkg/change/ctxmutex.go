package change

import (
	"context"
	"sync"
)

// ctxMutex is a mutex whose acquisition can give up when a context ends. A
// caller that bounds a flush with a deadline must be able to stop waiting for
// another flush to finish, and a sync.Mutex cannot be abandoned once Lock is
// called. The zero value is unlocked and ready to use.
type ctxMutex struct {
	once sync.Once
	ch   chan struct{}
}

func (m *ctxMutex) init() {
	m.once.Do(func() { m.ch = make(chan struct{}, 1) })
}

// Lock acquires the mutex, waiting for as long as it takes.
func (m *ctxMutex) Lock() {
	m.init()
	m.ch <- struct{}{}
}

// LockContext acquires the mutex, or returns the context's error if the
// context ends first. A context that has already ended never acquires it, even
// when the mutex is free.
func (m *ctxMutex) LockContext(ctx context.Context) error {
	m.init()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m.ch <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Unlock releases the mutex. It panics if the mutex is not held, as
// sync.Mutex does.
func (m *ctxMutex) Unlock() {
	m.init()
	select {
	case <-m.ch:
	default:
		panic("change: unlock of unlocked ctxMutex")
	}
}
