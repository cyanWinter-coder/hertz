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

package binding

import (
	inDecoder "github.com/cloudwego/hertz/pkg/app/server/binding/internal/decoder"
)

// FieldError describes a binding failure of a single struct field.
//
// FieldPath is the dot-joined path of the failed field, e.g. "Addr.Port".
// Err is the original failure reason (including errors returned by custom
// type decoders registered with RegTypeUnmarshal), it can be inspected with
// errors.Is/As.
type FieldError = inDecoder.FieldError

// BindErrors aggregates the failures of all fields that failed to bind in a
// single Bind call. It is returned only when more than one field failed;
// a single failed field keeps returning its original error unchanged.
//
// Use errors.As to extract it, e.g.:
//
//	var bindErrs binding.BindErrors
//	if errors.As(err, &bindErrs) {
//		for _, fieldErr := range bindErrs {
//			// fieldErr.FieldPath, fieldErr.Err
//		}
//	}
type BindErrors = inDecoder.BindErrors
