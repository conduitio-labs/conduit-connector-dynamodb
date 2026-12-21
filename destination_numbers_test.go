// Copyright © 2025 Meroxa, Inc.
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

package dynamodb

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/conduitio/conduit-commons/opencdc"
)

// TestConvertToAttributeValue_FloatsExact is the regression test for floats
// written with %f, which cut them to 6 decimal places: 1e-7 was stored as
// "0.000000", 0.1234567 as "0.123457", and a key of 1e-7 addressed the item
// with key 0. Every float must read back as the same float.
func TestConvertToAttributeValue_FloatsExact(t *testing.T) {
	for _, f := range []float64{0, 1e-7, 0.1234567, 123456.78901234, -2.5e-100, 1e125, 9.87654321e-130, math.MaxFloat32, 0.1 + 0.2} {
		av, err := convertToAttributeValue(f)
		if err != nil {
			t.Fatalf("%v: %v", f, err)
		}

		s := av.(*types.AttributeValueMemberN).Value
		back, err := strconv.ParseFloat(s, 64)
		if err != nil || back != f {
			t.Errorf("%v was written as %q, which reads back as %v", f, s, back)
		}
	}

	av, err := convertToAttributeValue(float32(0.1))
	if err != nil || av.(*types.AttributeValueMemberN).Value != "0.1" {
		t.Errorf("float32(0.1): %v, %v, want 0.1", av, err)
	}
}

// Values DynamoDB cannot store are refused with a code, never rounded.
func TestConvertToAttributeValue_FloatsRefused(t *testing.T) {
	for _, f := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), 5e-324, 1e-131, 1e126, math.MaxFloat64} {
		if _, err := convertToAttributeValue(f); !errors.Is(err, ErrNumberNotRepresentable) {
			t.Errorf("%v: %v, want %v", f, err, ErrNumberNotRepresentable)
		}
	}
}

// A refusal names the field path, not the value: nested lists and maps add
// their index or key, and no record data reaches the error.
func TestConvertToAttributeValue_RefusalNamesThePath(t *testing.T) {
	_, err := recordToDynamoDBItem(opencdc.Record{Payload: opencdc.Change{After: opencdc.StructuredData{
		"top": map[string]any{"inner": []any{1.5, 123456.789, math.Inf(1)}},
	}}})
	if !errors.Is(err, ErrNumberNotRepresentable) {
		t.Fatalf("got %v, want %v", err, ErrNumberNotRepresentable)
	}

	if msg := err.Error(); !strings.Contains(msg, "top: inner: [2]:") || strings.Contains(msg, "123456") {
		t.Fatalf("error %q: want the path top: inner: [2] and no values", msg)
	}
}

// Numbers are written in plain decimal notation, as AWS's marshaller writes
// them (attributevalue encode.go:768, strconv 'f'): never exponent form.
func TestConvertToAttributeValue_PlainDecimal(t *testing.T) {
	for f, want := range map[float64]string{
		1e-7:            "0.0000001",
		1234567:         "1234567",
		1.5e20:          "150000000000000000000",
		-2.5e-10:        "-0.00000000025",
		123456.78901234: "123456.78901234",
	} {
		av, err := convertToAttributeValue(f)
		if err != nil {
			t.Fatal(err)
		}

		if got := av.(*types.AttributeValueMemberN).Value; got != want {
			t.Errorf("%v was written as %q, want %q", f, got, want)
		}
	}
}
