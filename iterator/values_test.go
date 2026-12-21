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
	stypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

// TestNumberValue is the regression test for numbers passed on as strings:
// a DynamoDB number now becomes a float64 with the same value, integers
// included, so one attribute has one type; a number a float64 does not hold
// exactly is refused.
func TestNumberValue(t *testing.T) {
	for in, want := range map[string]any{
		"0":                0.0,
		"10":               10.0,
		"10.5":             10.5,
		"-123":             -123.0,
		"9007199254740991": 9007199254740991.0, // 2^53-1
		"0.1":              0.1,
		"123456.78901234":  123456.78901234,
		"1E-130":           1e-130,
		"1.5E-7":           1.5e-7,
	} {
		got, err := numberValue(in, false)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %#v, %v, want %#v", in, got, err, want)
		}
	}

	for _, in := range []string{
		"9007199254740992",                       // 2^53: a float64 holds it, but not 2^53+1, so integers from 2^53 on are refused
		"-9007199254740992",                      // -2^53
		"9007199254740993",                       // 2^53+1
		"1E+20",                                  // an integer, written with an exponent
		"1.5E+125",                               // likewise
		"12345678901234567890123456789012345678", // 38 digits
		"0.12345678901234567891",
		"1E+400",
		"not a number",
	} {
		if _, err := numberValue(in, false); !errors.Is(err, ErrNumberNotRepresentable) {
			t.Errorf("%s: %v, want %v", in, err, ErrNumberNotRepresentable)
		}
	}
}

// With numbers.asString every number is DynamoDB's exact text, including the
// ones a float64 does not hold.
func TestNumberValue_AsString(t *testing.T) {
	for _, in := range []string{"10", "10.5", "9007199254740993", "12345678901234567890123456789012345678", "1E-130"} {
		got, err := numberValue(in, true)
		if err != nil || got != in {
			t.Errorf("%s: got %#v, %v, want the same text", in, got, err)
		}
	}

	if _, err := numberValue("not a number", true); !errors.Is(err, ErrNumberNotRepresentable) {
		t.Errorf("a non-number was accepted as a string: %v", err)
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

	want := map[string]any{"ns": []any{1.0, 2.5}, "ss": []any{"a"}, "l": []any{7.0}}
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

// An attribute type the source does not know is refused, on the snapshot
// path and on the stream path, instead of becoming "<unknown>".
func TestAttrValue_UnknownRefused(t *testing.T) {
	s := &SnapshotIterator{}

	_, err := s.getRecMap(map[string]types.AttributeValue{"x": &types.UnknownUnionMember{Tag: "Z"}})
	if !errors.Is(err, ErrAttributeTypeUnsupported) {
		t.Fatalf("snapshot: got %v, want %v", err, ErrAttributeTypeUnsupported)
	}

	c := &CDCIterator{}

	_, err = c.getRecMap(map[string]stypes.AttributeValue{"x": &stypes.UnknownUnionMember{Tag: "Z"}})
	if !errors.Is(err, ErrAttributeTypeUnsupported) {
		t.Fatalf("stream: got %v, want %v", err, ErrAttributeTypeUnsupported)
	}
}

// The stream path converts numbers the same way as the snapshot path.
func TestAttrValue_StreamNumbers(t *testing.T) {
	c := &CDCIterator{}

	got, err := c.getRecMap(map[string]stypes.AttributeValue{
		"n":  &stypes.AttributeValueMemberN{Value: "10"},
		"ns": &stypes.AttributeValueMemberNS{Value: []string{"1", "2.5"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	if want := map[string]any{"n": 10.0, "ns": []any{1.0, 2.5}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}

	c.numbersAsString = true

	got, err = c.getRecMap(map[string]stypes.AttributeValue{"n": &stypes.AttributeValueMemberN{Value: "9007199254740993"}})
	if err != nil || got["n"] != "9007199254740993" {
		t.Fatalf("asString: got %#v, %v", got, err)
	}
}
