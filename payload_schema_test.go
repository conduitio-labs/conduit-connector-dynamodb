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
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-commons/schema/avro"
	sdk "github.com/conduitio/conduit-connector-sdk"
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

// nested returns an attribute type of n nested arrays around a string.
func nested(n int) json.RawMessage {
	t := `"string"`
	for i := 0; i < n; i++ {
		t = `{"type":"array","items":` + t + `}`
	}

	return json.RawMessage(t)
}

// The merge follows nesting only as deep as DynamoDB allows (32 levels): a
// type nested one level deeper is refused with the code, on both the
// both-images path and the one-image path, instead of recursing without bound.
func TestMergeTypes_DepthLimit(t *testing.T) {
	if _, err := mergeTypes(nested(maxNestingDepth), json.RawMessage(`"double"`), 0); err != nil {
		t.Fatalf("%d levels: %v", maxNestingDepth, err)
	}

	if _, err := optionalField("x", nested(maxNestingDepth)); err != nil {
		t.Fatalf("%d levels, one image: %v", maxNestingDepth, err)
	}

	if _, err := mergeTypes(nested(maxNestingDepth+1), json.RawMessage(`"double"`), 0); !errors.Is(err, ErrPayloadSchema) {
		t.Fatalf("%d levels: got %v, want %v", maxNestingDepth+1, err, ErrPayloadSchema)
	}

	if _, err := optionalField("x", nested(maxNestingDepth+1)); !errors.Is(err, ErrPayloadSchema) {
		t.Fatalf("%d levels, one image: got %v, want %v", maxNestingDepth+1, err, ErrPayloadSchema)
	}
}

// fixedSource returns one record, for running the SDK's schema extraction.
type fixedSource struct {
	sdk.UnimplementedSource
	rec opencdc.Record
}

func (f *fixedSource) Read(context.Context) (opencdc.Record, error) { return f.rec, nil }

// TestPayloadSubject_MatchesSDK: the SDK does not export how it names a
// payload schema's subject, so payloadSubject copies it. For every subject
// setting and collection case, the subject payloadSubject computes must equal
// the one the SDK attaches to the same record, so a change in the SDK fails
// here instead of registering the merged schema under another subject.
func TestPayloadSubject_MatchesSDK(t *testing.T) {
	for _, subj := range []*string{nil, lang.Ptr("payload"), lang.Ptr("custom"), lang.Ptr("a.b")} {
		for _, coll := range []string{"", "table", "my.table"} {
			ex := sdk.SourceWithSchemaExtraction{
				SchemaTypeStr:  "avro",
				PayloadEnabled: lang.Ptr(true),
				PayloadSubject: subj,
				KeyEnabled:     lang.Ptr(false),
			}

			md := opencdc.Metadata{}
			if coll != "" {
				md.SetCollection(coll)
			}

			want := payloadSubject(ex, md)

			if subj == nil {
				// The SDK always has the default set; nil here stands for it.
				ex.PayloadSubject = lang.Ptr("payload")
			}

			src := ex.Wrap(&fixedSource{rec: opencdc.Record{
				Metadata:  maps.Clone(md),
				Operation: opencdc.OperationCreate,
				Payload:   opencdc.Change{After: opencdc.StructuredData{"pk": "a"}},
			}})

			rec, err := src.Read(context.Background())
			if err != nil {
				t.Fatal(err)
			}

			got, err := rec.Metadata.GetPayloadSchemaSubject()
			if err != nil {
				t.Fatal(err)
			}

			if got != want {
				t.Errorf("subject %v, collection %q: the SDK attached %q, payloadSubject computes %q", subj, coll, got, want)
			}
		}
	}
}

// A field present in one image whose type cannot be merged (here, nested
// past DynamoDB's limit) refuses the whole schema with the code; it is never
// sent with a nil or partial type.
func TestMergeRecords_OptionalFieldErrorRefused(t *testing.T) {
	pk := field{Name: "pk", Type: json.RawMessage(`"string"`)}

	_, err := mergeRecords("record", []field{pk}, []field{pk, {Name: "deep", Type: nested(maxNestingDepth + 1)}})
	if !errors.Is(err, ErrPayloadSchema) || !strings.Contains(err.Error(), `attribute "deep"`) {
		t.Fatalf("got %v, want %v naming the attribute", err, ErrPayloadSchema)
	}
}

// TestMergedPayloadSchema_ListAndMapChangesRefused: the encoder resolves a
// list or a map only in a ["null", X] union, so an update that changes an
// attribute between a list or map and another type cannot be held by one
// schema. It is refused with the code, the attribute and the remedy, instead
// of failing in the SDK without a code on every restart (or changing a value).
func TestMergedPayloadSchema_ListAndMapChangesRefused(t *testing.T) {
	for name, tc := range map[string]struct{ before, after opencdc.StructuredData }{
		"list to NULL":   {opencdc.StructuredData{"pk": "a", "x": []any{"s"}}, opencdc.StructuredData{"pk": "a", "x": nil}},
		"number to list": {opencdc.StructuredData{"pk": "a", "x": 1.0}, opencdc.StructuredData{"pk": "a", "x": []any{"s"}}},
		"NULL to list":   {opencdc.StructuredData{"pk": "a", "x": nil}, opencdc.StructuredData{"pk": "a", "x": []any{"s"}}},
		"list to map": {
			opencdc.StructuredData{"pk": "a", "x": []any{"s"}},
			opencdc.StructuredData{"pk": "a", "x": map[string]any{"k": "s"}},
		},
		"map to NULL":   {opencdc.StructuredData{"pk": "a", "x": map[string]any{"k": "s"}}, opencdc.StructuredData{"pk": "a", "x": nil}},
		"map to number": {opencdc.StructuredData{"pk": "a", "x": map[string]any{"k": "s"}}, opencdc.StructuredData{"pk": "a", "x": 1.0}},
		"list element type": {
			opencdc.StructuredData{"pk": "a", "x": []any{"s"}},
			opencdc.StructuredData{"pk": "a", "x": []any{[]any{"s"}, 1.0}},
		},
		"map value type": {
			opencdc.StructuredData{"pk": "a", "x": map[string]any{"k": "s"}},
			opencdc.StructuredData{"pk": "a", "x": map[string]any{"k": map[string]any{"j": 1.0}, "i": "s"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			sch, changed, err := mergedPayloadSchema(tc.before, tc.after)
			if err == nil {
				// The merge may hold this change: then both images must
				// round-trip exactly.
				if !changed {
					return
				}

				for _, img := range []opencdc.StructuredData{tc.before, tc.after} {
					got := roundTrip(t, sch, img)
					if !reflect.DeepEqual(got["x"], img["x"]) {
						t.Fatalf("x: %#v round-trips as %#v", img["x"], got["x"])
					}
				}

				return
			}

			if !errors.Is(err, ErrPayloadSchema) {
				t.Fatalf("got %v, want %v", err, ErrPayloadSchema)
			}

			for _, want := range []string{`attribute "x"`, "sdk.schema.extract.payload.enabled: false"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error %q does not name %s", err, want)
				}
			}
		})
	}
}

// A list or map changed to or from NULL is held, not refused: a nil value is
// typed null in the merged schema, so the union stays ["null", X].
func TestMergedPayloadSchema_ListAndMapToNullHeld(t *testing.T) {
	for name, tc := range map[string]struct{ before, after opencdc.StructuredData }{
		"list to NULL": {opencdc.StructuredData{"pk": "a", "x": []any{"s"}}, opencdc.StructuredData{"pk": "a", "x": nil}},
		"NULL to list": {opencdc.StructuredData{"pk": "a", "x": nil}, opencdc.StructuredData{"pk": "a", "x": []any{"s"}}},
		"map to NULL":  {opencdc.StructuredData{"pk": "a", "x": map[string]any{"k": "s"}}, opencdc.StructuredData{"pk": "a", "x": nil}},
	} {
		t.Run(name, func(t *testing.T) {
			sch, changed, err := mergedPayloadSchema(tc.before, tc.after)
			if err != nil || !changed {
				t.Fatalf("got changed=%v, %v, want a merged schema", changed, err)
			}

			for _, img := range []opencdc.StructuredData{tc.before, tc.after} {
				if got := roundTrip(t, sch, img); !reflect.DeepEqual(got["x"], img["x"]) {
					t.Fatalf("x: %#v round-trips as %#v", img["x"], got["x"])
				}
			}
		})
	}
}

// roundTrips compares decoded values, not only encode errors: a default that
// fills an absent attribute is not a round trip.
func TestRoundTrips_ComparesValues(t *testing.T) {
	srd, err := avro.Parse([]byte(`{"type":"record","name":"r","fields":[{"name":"x","type":"string","default":"d"}]}`))
	if err != nil {
		t.Fatal(err)
	}

	if roundTrips(srd, opencdc.StructuredData{}, []field{{Name: "x"}}) {
		t.Fatal("an absent attribute decoded as its default counted as a round trip")
	}
}

// With payload schema extraction off (the workaround for refused updates),
// the source attaches no schema and no absent-attribute metadata: the record
// stays structured, and a removed attribute is simply missing from after.
func TestAttachPayloadSchema_ExtractionOff(t *testing.T) {
	s := &Source{}
	s.config.PayloadEnabled = lang.Ptr(false)

	rec := opencdc.Record{
		Metadata:  opencdc.Metadata{},
		Operation: opencdc.OperationUpdate,
		Payload: opencdc.Change{
			Before: opencdc.StructuredData{"pk": "a", "w": "b"},
			After:  opencdc.StructuredData{"pk": "a"},
		},
	}

	if err := s.attachPayloadSchema(context.Background(), &rec); err != nil {
		t.Fatal(err)
	}

	if len(rec.Metadata) != 0 {
		t.Fatalf("extraction off: the record carries metadata %v, want none", rec.Metadata)
	}
}

// The destination leaves out an attribute the source marked absent from the
// after image (an update removed it), and writes any other nil as NULL.
func TestRecordToItem_AbsentAndNull(t *testing.T) {
	rec := opencdc.Record{
		Metadata: opencdc.Metadata{MetadataAbsentAfter: `["gone"]`},
		Payload:  opencdc.Change{After: opencdc.StructuredData{"pk": "a", "gone": nil, "null": nil}},
	}

	item, err := recordToDynamoDBItem(rec)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := item["gone"]; ok {
		t.Errorf("the absent attribute was written: %#v", item["gone"])
	}

	if v, ok := item["null"].(*types.AttributeValueMemberNULL); !ok || !v.Value {
		t.Errorf("a NULL attribute was written as %#v, want NULL", item["null"])
	}

	// A listed attribute that holds a value is written: the list never
	// deletes a value.
	withValue := opencdc.Record{
		Metadata: opencdc.Metadata{MetadataAbsentAfter: `["x"]`},
		Payload:  opencdc.Change{After: opencdc.StructuredData{"pk": "a", "x": "v"}},
	}

	item, err = recordToDynamoDBItem(withValue)
	if err != nil {
		t.Fatal(err)
	}

	if v, ok := item["x"].(*types.AttributeValueMemberS); !ok || v.Value != "v" {
		t.Errorf("a listed attribute with a value was written as %#v, want S \"v\"", item["x"])
	}

	rec.Metadata = opencdc.Metadata{MetadataAbsentAfter: `not json`}
	if _, err := recordToDynamoDBItem(rec); !errors.Is(err, ErrAbsentMetadata) {
		t.Errorf("invalid metadata: got %v, want %v", err, ErrAbsentMetadata)
	}
}

// TestRecordToItem_RenamedAbsentAttributeRefused: a processor renamed a
// removed attribute (old to new) and left dynamodb.after.absent naming old.
// The nil now under new would be written as NULL, a silently changed item, so
// the destination stops with a code naming the attribute and the remedy.
func TestRecordToItem_RenamedAbsentAttributeRefused(t *testing.T) {
	rec := opencdc.Record{
		Metadata: opencdc.Metadata{MetadataAbsentAfter: `["old"]`},
		Payload:  opencdc.Change{After: opencdc.StructuredData{"pk": "a", "new": nil}},
	}

	_, err := recordToDynamoDBItem(rec)
	if !errors.Is(err, ErrAbsentMetadataStale) {
		t.Fatalf("got %v, want %v", err, ErrAbsentMetadataStale)
	}

	for _, want := range []string{`attribute "old"`, "sdk.schema.extract.payload.enabled: false"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error %q does not name %s", err, want)
		}
	}
}
