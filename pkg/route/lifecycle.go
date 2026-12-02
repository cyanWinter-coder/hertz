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

package route

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	errs "github.com/cloudwego/hertz/pkg/common/errors"
	"github.com/cloudwego/hertz/pkg/common/hlog"
)

// Phase is the explicit lifecycle phase of an Engine.
//
// The phase transitions are:
//
//	PhaseNew -> PhaseStarting -> PhaseRunning -> PhaseDraining -> PhaseStopped
//	                                   |              ^
//	                                   +--> PhaseStopping (Close) -> PhaseStopped
//
// A startup failure (Init/hook/listen error) transitions directly to
// PhaseStopped after rolling back the resources allocated for startup.
type Phase uint32

const (
	// PhaseNew is the zero value: the Engine has been created but Run has
	// not started yet.
	PhaseNew Phase = iota
	// PhaseStarting means Init/OnRun hooks are executing and listeners are
	// being bound.
	PhaseStarting
	// PhaseRunning means the engine is accepting connections and serving
	// requests.
	PhaseRunning
	// PhaseDraining means a graceful Shutdown has begun: listeners are closed
	// (no new connections) and in-flight requests are being drained.
	PhaseDraining
	// PhaseStopping means an immediate Close is in progress and all transport
	// resources are being released.
	PhaseStopping
	// PhaseStopped means Run has returned and the engine and its listener
	// resources have been released. The phase is terminal.
	PhaseStopped
)

// String returns the human readable name of the phase.
func (p Phase) String() string {
	switch p {
	case PhaseNew:
		return "new"
	case PhaseStarting:
		return "starting"
	case PhaseRunning:
		return "running"
	case PhaseDraining:
		return "draining"
	case PhaseStopping:
		return "stopping"
	case PhaseStopped:
		return "stopped"
	default:
		return fmt.Sprintf("unknown(%d)", uint32(p))
	}
}

// ErrDrainTimeout is returned by Shutdown when the exit deadline expires
// before every in-flight connection has finished draining. It wraps the
// underlying context/transport error so callers can distinguish a complete
// drain from a timeout and decide whether to force-close.
var ErrDrainTimeout = errs.NewPrivate("engine graceful shutdown timed out before all in-flight requests were drained")

// Phase returns the current lifecycle phase of the engine.
func (engine *Engine) Phase() Phase {
	return Phase(atomic.LoadUint32(&engine.phase))
}

func (engine *Engine) setPhase(phase Phase) {
	atomic.StoreUint32(&engine.phase, uint32(phase))
}

// Done returns a channel that is closed once Run has returned and the engine
// has reached PhaseStopped. It can be used to wait for a server started with
// `go engine.Run()` to fully stop.
func (engine *Engine) Done() <-chan struct{} {
	return engine.runDone
}

func (engine *Engine) markRunDone() {
	engine.runOnce.Do(func() {
		close(engine.runDone)
	})
}

// shutdownCoord is the single graceful-shutdown procedure shared by all
// Shutdown callers.
type shutdownCoord struct {
	mu   sync.Mutex
	done chan struct{}
	err  error
}

func newShutdownCoord() *shutdownCoord {
	return &shutdownCoord{done: make(chan struct{})}
}

func (coord *shutdownCoord) finish(err error) {
	coord.mu.Lock()
	coord.err = err
	close(coord.done)
	coord.mu.Unlock()
}

func (coord *shutdownCoord) wait(ctx context.Context) error {
	select {
	case <-coord.done:
		coord.mu.Lock()
		err := coord.err
		coord.mu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// closeCoord makes Close idempotent: the first call performs the transport
// stop and every later call waits for and returns the same result.
type closeCoord struct {
	mu   sync.Mutex
	done chan struct{}
	err  error
}

func newCloseCoord() *closeCoord {
	return &closeCoord{done: make(chan struct{})}
}

func (coord *closeCoord) finish(err error) {
	coord.mu.Lock()
	coord.err = err
	close(coord.done)
	coord.mu.Unlock()
}

func (coord *closeCoord) wait() error {
	<-coord.done
	coord.mu.Lock()
	err := coord.err
	coord.mu.Unlock()
	return err
}

// normalizeDrainError turns a transport shutdown error into an explicit drain
// result. Context deadline/cancellation means the drain budget was exhausted
// while connections were still active; report ErrDrainTimeout instead of
// silently returning nil. Other transport errors are returned unchanged.
func (engine *Engine) normalizeDrainError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) ||
		(ctx != nil && errors.Is(err, ctx.Err())) {
		hlog.SystemLogger().Errorf("Graceful shutdown drain incomplete: %v", err)
		return fmt.Errorf("%w: %v", ErrDrainTimeout, err)
	}
	return err
}
