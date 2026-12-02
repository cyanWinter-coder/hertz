/*
 * Copyright 2023 CloudWeGo Authors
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
 * MIT License
 *
 * Copyright (c) 2019-present Fenny and Contributors
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 *
 * This file may have been modified by CloudWeGo authors. All CloudWeGo
 * Modifications are Copyright 2023 CloudWeGo Authors
 */

package decoder

import (
	"fmt"
	"mime/multipart"
	"reflect"

	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/cloudwego/hertz/pkg/route/param"
)

type fieldDecoder interface {
	Decode(req *protocol.Request, params param.Params, reqValue reflect.Value) error
	// setFieldPath records the dot-joined path of the field, e.g. "Addr.Port".
	setFieldPath(path string)
	// FieldPath returns the dot-joined path of the field.
	FieldPath() string
}

type Decoder func(req *protocol.Request, params param.Params, rv reflect.Value) error

type DecodeConfig struct {
	LooseZeroMode                      bool
	DisableDefaultTag                  bool
	DisableStructFieldResolve          bool
	EnableDecoderUseNumber             bool
	EnableDecoderDisallowUnknownFields bool
	TypeUnmarshalFuncs                 map[reflect.Type]CustomizeDecodeFunc
}

func GetReqDecoder(rt reflect.Type, byTag string, config *DecodeConfig) (Decoder, error) {
	var decoders []fieldDecoder

	el := rt.Elem()
	if el.Kind() != reflect.Struct {
		return nil, fmt.Errorf("unsupported \"%s\" type binding", rt.String())
	}

	for i := 0; i < el.NumField(); i++ {
		if el.Field(i).PkgPath != "" && !el.Field(i).Anonymous {
			// ignore unexported field
			continue
		}

		dec, err := getFieldDecoder(parentInfos{[]reflect.Type{el}, []int{}, "", ""}, el.Field(i), i, byTag, config)
		if err != nil {
			return nil, err
		}

		if dec != nil {
			decoders = append(decoders, dec...)
		}
	}

	return func(req *protocol.Request, params param.Params, rv reflect.Value) error {
		// Decode every field and aggregate the failures with their field
		// paths, so that one Bind call reports all failed fields at once.
		var errs BindErrors
		for _, decoder := range decoders {
			err := decoder.Decode(req, params, rv)
			if err != nil {
				errs = append(errs, &FieldError{FieldPath: decoder.FieldPath(), Err: err})
			}
		}
		switch len(errs) {
		case 0:
			return nil
		case 1:
			// keep the single-error behavior unchanged: the original error
			// (and its message) is returned as-is.
			return errs[0].Err
		default:
			return errs
		}
	}, nil
}

type parentInfos struct {
	Types    []reflect.Type
	Indexes  []int
	JSONName string
	// Path is the dot-joined path of Go field names from the root struct,
	// e.g. "Addr" for the nested field Addr.Port.
	Path string
}

// withFieldPath sets the field path on decoders created for one struct field.
func withFieldPath(decs []fieldDecoder, path string) []fieldDecoder {
	for _, dec := range decs {
		dec.setFieldPath(path)
	}
	return decs
}

func getFieldDecoder(pInfo parentInfos, field reflect.StructField, index int, byTag string, config *DecodeConfig) ([]fieldDecoder, error) {
	for field.Type.Kind() == reflect.Ptr {
		field.Type = field.Type.Elem()
	}
	// skip anonymous definitions, like:
	// type A struct {
	// 		string
	// }
	if field.Type.Kind() != reflect.Struct && field.Anonymous {
		return nil, nil
	}

	// JSONName is like 'a.b.c' for 'required validate'
	fieldTagInfos, newParentJSONName := lookupFieldTags(field, pInfo.JSONName, config)
	if len(fieldTagInfos) == 0 && !config.DisableDefaultTag {
		fieldTagInfos, newParentJSONName = getDefaultFieldTags(field, pInfo.JSONName)
	}
	if len(byTag) != 0 {
		fieldTagInfos = getFieldTagInfoByTag(field, byTag)
	}

	// fieldPath is like 'Addr.Port' for error aggregation
	fieldPath := field.Name
	if len(pInfo.Path) != 0 {
		fieldPath = pInfo.Path + "." + field.Name
	}

	// customized type decoder has the highest priority
	if customizedFunc, exist := config.TypeUnmarshalFuncs[field.Type]; exist {
		dec, err := getCustomizedFieldDecoder(field, index, fieldTagInfos, pInfo.Indexes, customizedFunc, config)
		return withFieldPath(dec, fieldPath), err
	}

	// slice/array field decoder
	if field.Type.Kind() == reflect.Slice || field.Type.Kind() == reflect.Array {
		dec, err := getSliceFieldDecoder(field, index, fieldTagInfos, pInfo.Indexes, config)
		return withFieldPath(dec, fieldPath), err
	}

	// map filed decoder
	if field.Type.Kind() == reflect.Map {
		dec, err := getMapTypeTextDecoder(field, index, fieldTagInfos, pInfo.Indexes, config)
		return withFieldPath(dec, fieldPath), err
	}

	// struct field will be resolved recursively
	if field.Type.Kind() == reflect.Struct {
		var decoders []fieldDecoder
		el := field.Type
		// todo: more built-in common struct binding, ex. time...
		switch el {
		case reflect.TypeOf(multipart.FileHeader{}): // file binding
			dec, err := getMultipartFileDecoder(field, index, fieldTagInfos, pInfo.Indexes, config)
			return withFieldPath(dec, fieldPath), err
		}
		if !config.DisableStructFieldResolve { // decode struct type separately
			structFieldDecoder, err := getStructTypeFieldDecoder(field, index, fieldTagInfos, pInfo.Indexes, config)
			if err != nil {
				return nil, err
			}
			if structFieldDecoder != nil {
				decoders = append(decoders, withFieldPath(structFieldDecoder, fieldPath)...)
			}
		}

		// prevent infinite recursion when struct field with the same name as a struct
		if hasSameType(pInfo.Types, el) {
			return decoders, nil
		}

		pIdx := pInfo.Indexes
		if !field.Anonymous {
			pInfo.JSONName = newParentJSONName
			pInfo.Path = fieldPath
		}
		for i := 0; i < el.NumField(); i++ {
			if el.Field(i).PkgPath != "" && !el.Field(i).Anonymous {
				// ignore unexported field
				continue
			}
			var idxes []int
			if len(pInfo.Indexes) > 0 {
				idxes = append(idxes, pIdx...)
			}
			idxes = append(idxes, index)
			pInfo.Indexes = idxes
			pInfo.Types = append(pInfo.Types, el)
			dec, err := getFieldDecoder(pInfo, el.Field(i), i, byTag, config)
			if err != nil {
				return nil, err
			}
			if dec != nil {
				decoders = append(decoders, dec...)
			}
		}

		return decoders, nil
	}

	// base type decoder
	dec, err := getBaseTypeTextDecoder(field, index, fieldTagInfos, pInfo.Indexes, config)
	return withFieldPath(dec, fieldPath), err
}

// hasSameType determine if the same type is present in the parent-child relationship
func hasSameType(pts []reflect.Type, ft reflect.Type) bool {
	for _, pt := range pts {
		if reflect.DeepEqual(getElemType(pt), getElemType(ft)) {
			return true
		}
	}
	return false
}
