/*
 * Copyright 2024 CloudWeGo Authors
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

package decoder

import (
	"strings"
)

// FieldError describes a binding failure of a single struct field.
//
// FieldPath is the dot-joined path of the failed field, e.g. "Addr.Port".
// Err is the original failure reason, it can be inspected with errors.Is/As.
type FieldError struct {
	FieldPath string
	Err       error
}

func (e *FieldError) Error() string {
	if e == nil || e.Err == nil {
		return ""
	}
	if len(e.FieldPath) == 0 {
		return e.Err.Error()
	}
	return e.FieldPath + ": " + e.Err.Error()
}

// Unwrap returns the original failure reason.
func (e *FieldError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// BindErrors aggregates the failures of all fields that failed to bind
// in a single Bind call.
type BindErrors []*FieldError

func (errs BindErrors) Error() string {
	msgs := make([]string, 0, len(errs))
	for _, err := range errs {
		if err == nil {
			continue
		}
		msgs = append(msgs, err.Error())
	}
	return strings.Join(msgs, "; ")
}

// Unwrap returns the underlying field errors so that errors.Is/As can
// reach the original failure reason of every failed field.
func (errs BindErrors) Unwrap() []error {
	out := make([]error, 0, len(errs))
	for _, err := range errs {
		if err == nil {
			continue
		}
		out = append(out, err)
	}
	return out
}
