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
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// TestNumberValue is the regression test for numbers passed on as strings:
// a DynamoDB number now becomes an int64 or a float64 with the same value,
// or is refused when neither holds it exactly.
func TestNumberValue(t *testing.T) {
	for in, want := range map[string]any{
		"0":                    int64(0),
		"123":                  int64(123),
		"-9223372036854775808": int64(-9223372036854775808),
		"0.1":                  0.1,
		"123456.78901234":      123456.78901234,
		"1E-130":               1e-130,
		"1.5E+125":             1.5e125,
	} {
		got, err := numberValue(in)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %#v, %v, want %#v", in, got, err, want)
		}
	}

	for _, in := range []string{
		"12345678901234567890123456789012345678", // 38 digits
		"0.12345678901234567891",
		"9223372036854775808", // 2^63: a float64 holds it, but writes it back as 9223372036854776000
		"9223372036854775809", // 2^63+1
		"not a number",
	} {
		if _, err := numberValue(in); !errors.Is(err, ErrNumberNotRepresentable) {
			t.Errorf("%s: %v, want %v", in, err, ErrNumberNotRepresentable)
		}
	}
}

// Sets become []any so a record can carry them; a number set converts each
// member; an unknown attribute type is refused instead of "<unknown>".
func TestAttrValue_SetsAndUnknown(t *testing.T) {
	s := &SnapshotIterator{}

	got, err := s.getRecMap(map[string]types.AttributeValue{
		"ns": &types.AttributeValueMemberNS{Value: []string{"1", "2.5"}},
		"ss": &types.AttributeValueMemberSS{Value: []string{"a"}},
		"l":  &types.AttributeValueMemberL{Value: []types.AttributeValue{&types.AttributeValueMemberN{Value: "7"}}},
	})
	if err != nil {
		t.Fatal(err)
	}

	want := map[string]any{"ns": []any{int64(1), 2.5}, "ss": []any{"a"}, "l": []any{int64(7)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}

	_, err = s.getRecMap(map[string]types.AttributeValue{
		"m": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"bad": &types.AttributeValueMemberN{Value: "12345678901234567890123456789012345678"},
		}},
	})
	if !errors.Is(err, ErrNumberNotRepresentable) || err.Error()[:7] != "m: bad:" {
		t.Fatalf("got %v, want %v with the path m: bad", err, ErrNumberNotRepresentable)
	}
}

func TestAttrValue_UnknownRefused(t *testing.T) {
	s := &SnapshotIterator{}

	_, err := s.getRecMap(map[string]types.AttributeValue{"x": &types.UnknownUnionMember{Tag: "Z"}})
	if !errors.Is(err, ErrAttributeTypeUnsupported) {
		t.Fatalf("got %v, want %v", err, ErrAttributeTypeUnsupported)
	}
}
