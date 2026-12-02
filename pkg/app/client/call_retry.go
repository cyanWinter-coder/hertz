/*
 * Copyright 2022 CloudWeGo Authors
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

package client

import (
	"context"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client/retry"
	"github.com/cloudwego/hertz/pkg/protocol"
)

// doWithRetry executes one logical Client.Do call together with its automatic
// attempt sequence. It is the terminal endpoint of the client middleware
// chain, so service-discovery middlewares run once per logical call and bind
// a selection intent to the request.
//
// Every attempt goes through c.do, which resolves the HostClient for the
// current request host. Before each retry the per-call re-selection hook
// installed by the service-discovery middleware is invoked; it re-confirms
// the instance generation and may repoint the request at an instance from a
// refreshed list. This keeps a retry from being pinned to the old instance
// when the discovery list is refreshed concurrently.
//
// Automatic retries are only allowed for replayable requests: a body backed
// by retained bytes can be sent again, while a one-shot body stream is
// consumed (and possibly closed) by the first write and must not be replayed.
// The replayability decision is captured before the first attempt and is a
// hard gate even for a user-supplied RetryIfFunc.
//
// The policy loop mirrors the historical HostClient.Do retry loop and is
// driven by Client.RetryIfFunc together with ClientOptions.RetryConfig (the
// supported way to configure request retries). When no custom retry predicate
// is set the call is executed once here; HostClient keeps its
// connection-level stale-pool recovery, which has its own replayability
// guard. This preserves the previous default behavior.
func (c *Client) doWithRetry(ctx context.Context, req *protocol.Request, resp *protocol.Response) error {
	retryCfg := c.options.RetryConfig
	maxAttempts := uint(1)
	if retryCfg != nil && retryCfg.MaxAttemptTimes > 0 {
		maxAttempts = retryCfg.MaxAttemptTimes
	}

	// Capture body replayability before the first attempt writes the body;
	// after a streaming body is written its stream reference is cleared.
	replayable := req.IsReplayable()

	var (
		attempts uint
		err      error
	)
	for {
		select {
		case <-ctx.Done():
			req.CloseBodyStream() //nolint:errcheck
			return ctx.Err()
		default:
		}

		if attempts > 0 {
			// Re-confirm the selection intent / instance generation before
			// issuing the next retry attempt.
			if hook := req.Options().ReselectHook(); hook != nil {
				if _, _, hookErr := hook(ctx); hookErr != nil {
					return hookErr
				}
			}
		}

		err = c.do(ctx, req, resp)

		// Without a user-supplied retry predicate the client-level policy
		// loop stays out of the way; the transport-level stale connection
		// recovery remains inside HostClient with its replay guard.
		if c.RetryIfFunc == nil {
			return err
		}

		// Never replay an already consumed one-shot body, even when the
		// custom retry predicate would request another attempt.
		if !replayable {
			return err
		}

		attempts++
		if attempts >= maxAttempts {
			break
		}
		if !c.RetryIfFunc(req, resp, err) {
			break
		}

		wait := retry.Delay(attempts, err, retryCfg)
		if wait <= 0 {
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			req.CloseBodyStream() //nolint:errcheck
			return ctx.Err()
		case <-timer.C:
		}
	}

	return err
}
