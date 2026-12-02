/*
 * Copyright 2026 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
)

// ListenerProvider is implemented by transporters that own the net.Listener
// they are serving on.
type ListenerProvider interface {
	Listener() net.Listener
}

// TransporterNamer is implemented by transporters that want to report a
// human readable name instead of their reflected Go type.
type TransporterNamer interface {
	TransporterName() string
}

type childExit struct {
	index int
	err   error
}

// MultiTransporter coordinates a group of Transporters that all serve the
// same OnData callback. It is used when a single Engine listens on several
// listeners (for example plain TCP plus TLS, or several ports).
//
// Lifecycle semantics:
//
//   - ListenAndServe starts every child and blocks until all of them exit.
//   - If any child fails to start (or panics while binding), the already
//     started children are closed as rollback and the first failure is
//     returned.
//   - Shutdown drains every child concurrently and returns the joined
//     errors.
//   - Close is idempotent and force-stops every child.
type MultiTransporter struct {
	children []Transporter

	closeOnce sync.Once
	closeErr  error
}

// NewMultiTransporter wraps the given child transporters as one.
func NewMultiTransporter(children ...Transporter) *MultiTransporter {
	return &MultiTransporter{children: children}
}

// Children returns the wrapped transporters.
func (m *MultiTransporter) Children() []Transporter {
	return m.children
}

// TransporterName reports the group name used in startup logs.
func (m *MultiTransporter) TransporterName() string {
	return "multi"
}

// Listener returns the first non-nil listener owned by a child, so that
// Engine.IsRunning and other ListenerProvider based checks keep working.
func (m *MultiTransporter) Listener() net.Listener {
	for _, child := range m.children {
		if provider, ok := child.(ListenerProvider); ok {
			if ln := provider.Listener(); ln != nil {
				return ln
			}
		}
	}
	return nil
}

// ListenAndServe starts all children and waits for all of them to exit.
func (m *MultiTransporter) ListenAndServe(onData OnData) error {
	exitCh := make(chan childExit, len(m.children))
	var wg sync.WaitGroup

	for i, child := range m.children {
		wg.Add(1)
		go func(index int, t Transporter) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					exitCh <- childExit{
						index: index,
						err:   fmt.Errorf("listener transporter %d panicked: %v", index, r),
					}
				}
			}()
			exitCh <- childExit{index: index, err: t.ListenAndServe(onData)}
		}(i, child)
	}

	var firstErr error
	exited := 0
	for exited < len(m.children) {
		exit := <-exitCh
		exited++
		if exit.err != nil && firstErr == nil {
			firstErr = exit.err
			// Roll back every listener resource that was started before the
			// failure. Close is idempotent, so this is safe even if other
			// children are already exiting.
			_ = m.Close()
		}
	}
	wg.Wait()

	return firstErr
}

// Shutdown gracefully shuts down every child concurrently.
func (m *MultiTransporter) Shutdown(ctx context.Context) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, child := range m.children {
		wg.Add(1)
		go func(t Transporter) {
			defer wg.Done()
			if err := t.Shutdown(ctx); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(child)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Close force-closes every child exactly once. Repeated calls return the
// result of the first close.
func (m *MultiTransporter) Close() error {
	m.closeOnce.Do(func() {
		var (
			wg   sync.WaitGroup
			mu   sync.Mutex
			errs []error
		)
		for _, child := range m.children {
			wg.Add(1)
			go func(t Transporter) {
				defer wg.Done()
				if err := t.Close(); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
			}(child)
		}
		wg.Wait()
		m.closeErr = errors.Join(errs...)
	})
	return m.closeErr
}
