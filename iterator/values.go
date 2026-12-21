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
	// member of NS) that a float64 does not hold exactly: an integer of 2^53
	// or more in magnitude, or a decimal with more digits than a float64
	// holds. DynamoDB numbers have up to 38 significant digits. Such a value
	// is refused rather than rounded (invariant 6); numbers.asString passes
	// every number on as its exact decimal text instead.
	ErrNumberNotRepresentable = errors.New("dynamodb.source.number_not_representable")
	// ErrAttributeTypeUnsupported is returned for an attribute value type the
	// source does not know. It used to be replaced by the string "<unknown>".
	ErrAttributeTypeUnsupported = errors.New("dynamodb.source.attribute_type_unsupported")
	// ErrSetUnsupported is returned for a set attribute (NS, SS or BS) when
	// sets.asList is off. A record has no set type: a set would arrive as a
	// list, and a DynamoDB destination would write it back as a list (L), a
	// silent type change. Up to v0.4.3 an item with a set failed at the
	// plugin boundary, so refusing it is not a regression.
	ErrSetUnsupported = errors.New("dynamodb.source.set_unsupported")
)

// Options are the source settings that decide how attribute values convert.
type Options struct {
	// NumbersAsString passes every number on as DynamoDB's decimal text.
	NumbersAsString bool
	// SetsAsList passes sets on as lists instead of refusing them.
	SetsAsList bool
}

// errSet is ErrSetUnsupported with the remedy.
func errSet(kind string) error {
	return fmt.Errorf("%w: a %s attribute; set sets.asList: true to read sets as lists (a DynamoDB destination "+
		"then writes a list, L, not a set)", ErrSetUnsupported, kind)
}

// maxExactInt is 2^53: every integer below it in magnitude is a float64
// exactly, and from it on some are not, so a consumer could not tell which.
var maxExactInt = new(big.Int).Lsh(big.NewInt(1), 53)

// numberValue converts a DynamoDB number. Every number becomes a float64, so
// one attribute has one type whatever its values (an update from 10 to 10.5
// keeps the schema). A number a float64 does not hold exactly is refused.
// With asString every number is passed on as DynamoDB's exact decimal text.
func numberValue(n string, asString bool) (any, error) {
	exact, ok := new(big.Rat).SetString(n)
	if !ok {
		return nil, fmt.Errorf("%w: not a decimal number", ErrNumberNotRepresentable)
	}

	if asString {
		return n, nil
	}

	// guard: int-below-2-53 tests=TestNumberValue
	if exact.IsInt() && new(big.Int).Abs(exact.Num()).Cmp(maxExactInt) >= 0 {
		return nil, fmt.Errorf("%w: an integer of 2^53 or more; set numbers.asString to read it exactly",
			ErrNumberNotRepresentable)
	}

	f, err := strconv.ParseFloat(n, 64)
	if err != nil {
		return nil, fmt.Errorf("%w: outside float64's range; set numbers.asString to read it exactly",
			ErrNumberNotRepresentable)
	}

	// guard: number-roundtrip tests=TestNumberValue
	back, _ := new(big.Rat).SetString(strconv.FormatFloat(f, 'f', -1, 64))
	if back == nil || back.Cmp(exact) != 0 {
		return nil, fmt.Errorf("%w: more digits than a float64 holds exactly; set numbers.asString to read it exactly",
			ErrNumberNotRepresentable)
	}

	return f, nil
}

func numberSet(ns []string, o Options) ([]any, error) {
	// guard: set-refused tests=TestAttrValue_SetsRefused
	if !o.SetsAsList {
		return nil, errSet("number set (NS)")
	}

	out := make([]any, len(ns))

	for i, n := range ns {
		v, err := numberValue(n, o.NumbersAsString)
		if err != nil {
			return nil, fmt.Errorf("[%d]: %w", i, err)
		}

		out[i] = v
	}

	return out, nil
}

// stringSet and binarySet return []any: a []string or [][]byte is not a
// value a record payload can carry through Conduit (structpb).
func stringSet(ss []string, o Options) ([]any, error) {
	// guard: set-refused tests=TestAttrValue_SetsRefused
	if !o.SetsAsList {
		return nil, errSet("string set (SS)")
	}

	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}

	return out, nil
}

func binarySet(bs [][]byte, o Options) ([]any, error) {
	// guard: set-refused tests=TestAttrValue_SetsRefused
	if !o.SetsAsList {
		return nil, errSet("binary set (BS)")
	}

	out := make([]any, len(bs))
	for i, b := range bs {
		out[i] = b
	}

	return out, nil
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
