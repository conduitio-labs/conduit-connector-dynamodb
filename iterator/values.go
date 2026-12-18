// Copyright © 2024 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package iterator

import (
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

var (
	// ErrNumberNotRepresentable is returned for a DynamoDB number (N or a
	// member of NS) that neither an int64 nor a float64 holds exactly.
	// DynamoDB numbers have up to 38 significant digits; a record carries
	// int64 or float64. Such a value is refused rather than rounded
	// (invariant 6).
	ErrNumberNotRepresentable = errors.New("dynamodb.source.number_not_representable")
	// ErrAttributeTypeUnsupported is returned for an attribute value type the
	// source does not know. It used to be replaced by the string "<unknown>".
	ErrAttributeTypeUnsupported = errors.New("dynamodb.source.attribute_type_unsupported")
)

// numberValue converts a DynamoDB number to an int64 when it is an integer
// in int64's range, otherwise to the float64 whose shortest decimal is the
// same number. A number that would change (more than float64's ~17
// significant digits, or an integer outside int64 that a float64 does not
// hold exactly) is refused. The error names no value.
//
// Before, numbers were passed on as strings: a silent type change, so a
// DynamoDB-to-DynamoDB pipeline turned N attributes into S attributes.
func numberValue(n string) (any, error) {
	exact, ok := new(big.Rat).SetString(n)
	if !ok {
		return nil, fmt.Errorf("%w: not a decimal number", ErrNumberNotRepresentable)
	}

	if exact.IsInt() && exact.Num().IsInt64() {
		return exact.Num().Int64(), nil
	}

	f, err := strconv.ParseFloat(n, 64)
	if err != nil {
		return nil, fmt.Errorf("%w: outside float64's range", ErrNumberNotRepresentable)
	}

	// guard: number-roundtrip tests=TestNumberValue
	back, _ := new(big.Rat).SetString(strconv.FormatFloat(f, 'f', -1, 64))
	if back == nil || back.Cmp(exact) != 0 {
		return nil, fmt.Errorf("%w: more digits than a float64 holds exactly", ErrNumberNotRepresentable)
	}

	return f, nil
}

func numberSet(ns []string) ([]any, error) {
	out := make([]any, len(ns))

	for i, n := range ns {
		v, err := numberValue(n)
		if err != nil {
			return nil, fmt.Errorf("[%d]: %w", i, err)
		}

		out[i] = v
	}

	return out, nil
}

// stringSet and binarySet return []any: a []string or [][]byte is not a
// value a record payload can carry through Conduit (structpb).
func stringSet(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}

	return out
}

func binarySet(bs [][]byte) []any {
	out := make([]any, len(bs))
	for i, b := range bs {
		out[i] = b
	}

	return out
}

// fieldPath prefixes an error with the attribute name or list index.
func fieldPath(name string, err error) error {
	if name == "" || strings.HasPrefix(name, "[") {
		return fmt.Errorf("%s%w", name, err)
	}

	return fmt.Errorf("%s: %w", name, err)
}

// keyText is a key value as the position stores it: a float in the same
// plain decimal DynamoDB shows, not in Go's exponent form.
func keyText(v any) string {
	if f, ok := v.(float64); ok {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}

	return fmt.Sprintf("%v", v)
}
