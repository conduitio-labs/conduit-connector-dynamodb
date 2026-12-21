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

package dynamodb

import (
	"reflect"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-commons/schema/avro"
)

// roundTrip encodes v with the schema text and decodes it back.
func roundTrip(t *testing.T, sch []byte, v opencdc.StructuredData) opencdc.StructuredData {
	t.Helper()

	srd, err := avro.Parse(sch)
	if err != nil {
		t.Fatal(err)
	}

	b, err := srd.Marshal(v)
	if err != nil {
		t.Fatalf("encode %v: %v", v, err)
	}

	var out opencdc.StructuredData
	if err := srd.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}

	return out
}

// TestMergedPayloadSchema: the merged schema encodes both images of an
// update, whatever changed between them, and every attribute survives the
// round trip; an attribute absent from one image decodes as null there.
func TestMergedPayloadSchema(t *testing.T) {
	for name, tc := range map[string]struct{ before, after opencdc.StructuredData }{
		"attribute added":   {opencdc.StructuredData{"pk": "a"}, opencdc.StructuredData{"pk": "a", "w": "b"}},
		"attribute removed": {opencdc.StructuredData{"pk": "a", "w": "b"}, opencdc.StructuredData{"pk": "a"}},
		"type changed":      {opencdc.StructuredData{"pk": "a", "v": 10.0}, opencdc.StructuredData{"pk": "a", "v": "ten"}},
		"to NULL":           {opencdc.StructuredData{"pk": "a", "v": 10.0}, opencdc.StructuredData{"pk": "a", "v": nil}},
		"list items changed": {
			opencdc.StructuredData{"pk": "a", "l": []any{"x"}},
			opencdc.StructuredData{"pk": "a", "l": []any{1.0, []byte{1}}},
		},
		"map values changed": {
			opencdc.StructuredData{"pk": "a", "m": map[string]any{"k": "x"}},
			opencdc.StructuredData{"pk": "a", "m": map[string]any{"k": 1.5, "j": true}},
		},
		"numbers as strings and sets as lists": {
			opencdc.StructuredData{"pk": "a", "n": "10", "tags": []any{"x"}},
			opencdc.StructuredData{"pk": "a", "n": "10.5", "tags": []any{"x", "y"}, "ns": []any{"1"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			sch, changed, err := mergedPayloadSchema(tc.before, tc.after)
			if err != nil {
				t.Fatal(err)
			}

			if !changed {
				// Same shape: the SDK's schema from after encodes both.
				return
			}

			for _, img := range []opencdc.StructuredData{tc.before, tc.after} {
				got := roundTrip(t, sch, img)
				for k, v := range img {
					if !reflect.DeepEqual(got[k], v) {
						t.Errorf("%s: %#v round-trips as %#v", k, v, got[k])
					}
				}

				for k, v := range got {
					if _, ok := img[k]; !ok && v != nil {
						t.Errorf("%s: absent, decodes as %#v, want nil", k, v)
					}
				}
			}
		})
	}
}

// Images with the same shape need no schema of their own.
func TestMergedPayloadSchema_SameShape(t *testing.T) {
	_, changed, err := mergedPayloadSchema(opencdc.StructuredData{"pk": "a", "v": "x"}, opencdc.StructuredData{"pk": "a", "v": "y"})
	if err != nil || changed {
		t.Fatalf("got changed=%v, %v, want no schema", changed, err)
	}
}
