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
	"fmt"
	"reflect"
	"sort"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-commons/schema/avro"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/schema"
)

// ErrPayloadSchema is returned when the source cannot build one payload
// schema that holds both images of an update. It is not expected for any
// DynamoDB value (see mergeTypes); it exists so that such a record stops with
// a code instead of being encoded with a schema that drops data.
var ErrPayloadSchema = errors.New("dynamodb.source.payload_schema")

// MetadataAbsentAfter is the metadata key that lists, as a JSON array, the
// attributes the merged payload schema holds but the after image lacks. Such
// an attribute decodes as null, the same as a DynamoDB NULL, so a DynamoDB
// destination reads this list to leave it out of the item instead of writing
// NULL (an update that removed the attribute).
const MetadataAbsentAfter = "dynamodb.after.absent"

// attachPayloadSchema gives an update record one payload schema that holds
// both its images, when they differ in shape.
//
// The SDK's schema extraction builds the payload schema from Payload.After
// alone and encodes Payload.Before with it (conduit-connector-sdk v0.14.1,
// source_middleware.go). When an update adds an attribute, Before lacks a
// required field and the record fails to encode ("avro: missing required
// field"), on every restart (#435). When an update removes an attribute, the
// encoder drops Before's extra field without an error. So when the two
// images' schemas differ, the source registers a schema whose fields are the
// union of both (a field missing from one image is optional, default null;
// a field whose type differs is a union of both types) under the subject the
// SDK would use, and attaches it, so the SDK encodes both images with it.
// Invariant 6: no attribute is dropped or coerced; an attribute absent from
// one image decodes as null there.
//
// Records with one image, and updates whose images have the same shape, are
// left to the SDK unchanged.
func (s *Source) attachPayloadSchema(ctx context.Context, rec *opencdc.Record) error {
	ex := s.config.SourceWithSchemaExtraction
	// Extraction off is the workaround for refused updates: the record stays
	// structured and needs nothing from here.
	// guard: extraction-off-untouched tests=TestAttachPayloadSchema_ExtractionOff
	if ex.PayloadEnabled == nil || !*ex.PayloadEnabled || ex.SchemaType() != schema.TypeAvro {
		return nil
	}

	before, okB := rec.Payload.Before.(opencdc.StructuredData)
	after, okA := rec.Payload.After.(opencdc.StructuredData)
	if !okB || !okA {
		return nil
	}

	merged, changed, err := mergedPayloadSchema(before, after)
	if err != nil {
		return err
	}

	// guard: before-after-schema tests=TestSource_UpdateAddsAndRemovesAttribute|TestMergedPayloadSchema
	if !changed {
		return nil
	}

	sch, err := schema.Create(ctx, schema.TypeAvro, payloadSubject(ex, rec.Metadata), merged)
	if err != nil {
		return fmt.Errorf("%w: register the update's payload schema: %w", ErrPayloadSchema, err)
	}

	absent := make([]string, 0)
	for k := range before {
		if _, ok := after[k]; !ok {
			absent = append(absent, k)
		}
	}

	if len(absent) > 0 {
		sort.Strings(absent)

		b, err := json.Marshal(absent)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrPayloadSchema, err)
		}

		if rec.Metadata == nil {
			rec.Metadata = opencdc.Metadata{}
		}

		// guard: absent-after-marked tests=TestDynamoToDynamo_UpdatesMatchSource
		rec.Metadata[MetadataAbsentAfter] = string(b)
	}

	schema.AttachPayloadSchemaToRecord(*rec, sch)

	return nil
}

// payloadSubject is the subject the SDK's schema extraction gives a record's
// payload schema: the configured subject, prefixed with the record's
// collection and a dot. The SDK does not export its builder
// (conduit-connector-sdk v0.14.1, source_middleware.go,
// extractPayloadSchema), so TestPayloadSubject_MatchesSDK compares this with
// what the SDK attaches, for every subject and collection case, and fails on
// drift.
func payloadSubject(ex sdk.SourceWithSchemaExtraction, md opencdc.Metadata) string {
	subject := "payload"
	if ex.PayloadSubject != nil {
		subject = *ex.PayloadSubject
	}

	if collection, err := md.GetCollection(); err == nil {
		subject = collection + "." + subject
	}

	return subject
}

// maxNestingDepth bounds the recursion of mergeTypes. DynamoDB allows nested
// attributes up to 32 levels deep ("Nested attribute depth", Amazon DynamoDB
// Developer Guide, Service, account, and table quotas:
// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html).
// Depth 0 is an attribute's own type and each list or map adds one, so a
// value inside 32 nested containers is accepted and one inside 33 is refused:
// it is not a DynamoDB value.
const maxNestingDepth = 32

// mergedPayloadSchema returns an Avro record schema that holds both images,
// and whether it differs from the schema of after alone.
func mergedPayloadSchema(before, after opencdc.StructuredData) ([]byte, bool, error) {
	sb, err := avro.SerdeForType(before)
	if err != nil {
		return nil, false, fmt.Errorf("%w: before image: %w", ErrPayloadSchema, err)
	}

	sa, err := avro.SerdeForType(after)
	if err != nil {
		return nil, false, fmt.Errorf("%w: after image: %w", ErrPayloadSchema, err)
	}

	if sb.String() == sa.String() {
		return nil, false, nil
	}

	var rb, ra recordSchema
	if err := json.Unmarshal([]byte(sb.String()), &rb); err != nil {
		return nil, false, fmt.Errorf("%w: %w", ErrPayloadSchema, err)
	}

	if err := json.Unmarshal([]byte(sa.String()), &ra); err != nil {
		return nil, false, fmt.Errorf("%w: %w", ErrPayloadSchema, err)
	}

	// The extractor types a nil value as ["null","string"], a guess. In the
	// merged schema a nil value needs only null, which keeps a list or map
	// changed to or from NULL in a ["null", X] union the encoder resolves.
	// guard: nil-typed-null tests=TestMergedPayloadSchema_ListAndMapToNullHeld
	nullForNil(rb.Fields, before)
	nullForNil(ra.Fields, after)

	out, err := mergeRecords(ra.Name, rb.Fields, ra.Fields)
	if err != nil {
		return nil, false, err
	}

	b, err := json.Marshal(out)
	if err != nil {
		return nil, false, fmt.Errorf("%w: %w", ErrPayloadSchema, err)
	}

	// The result must be a valid schema that the SDK can use.
	srd, err := avro.Parse(b)
	if err != nil {
		return nil, false, fmt.Errorf("%w: %w", ErrPayloadSchema, err)
	}

	// Invariant 6: both images must come back exactly as they went in (an
	// absent attribute as nil). The encoder resolves a list or a map only in
	// a ["null", X] union; in a wider union it fails or changes the value. So
	// a schema that does not round-trip both images is refused, never used.
	// guard: merged-schema-round-trips tests=TestMergedPayloadSchema_ListAndMapChangesRefused|TestRoundTrips_ComparesValues
	for _, img := range []opencdc.StructuredData{before, after} {
		if !roundTrips(srd, img, out.Fields) {
			return nil, false, fmt.Errorf("%w: attribute %q changes between a list or map and another type in one "+
				"update, which one Avro schema cannot hold for both images; set sdk.schema.extract.payload.enabled: "+
				"false to read such updates without a payload schema", ErrPayloadSchema, badAttribute(out.Fields, before, after))
		}
	}

	return b, true, nil
}

// roundTrips reports whether img encodes with srd and decodes back exactly,
// with every attribute of fields that img lacks decoding as nil.
func roundTrips(srd *avro.Serde, img opencdc.StructuredData, fields []field) bool {
	enc, err := srd.Marshal(img)
	if err != nil {
		return false
	}

	var got opencdc.StructuredData
	if err := srd.Unmarshal(enc, &got); err != nil {
		return false
	}

	want := make(opencdc.StructuredData, len(fields))
	for _, f := range fields {
		want[f.Name] = img[f.Name] // nil when absent
	}

	return reflect.DeepEqual(map[string]any(got), map[string]any(want))
}

// badAttribute names the first attribute that does not round-trip on its
// own, for the error. It names the attribute, never a value.
func badAttribute(fields []field, before, after opencdc.StructuredData) string {
	for _, f := range fields {
		one := recordSchema{Name: "record", Type: avroRecord, Fields: []field{f}}

		b, err := json.Marshal(one)
		if err != nil {
			return f.Name
		}

		srd, err := avro.Parse(b)
		if err != nil {
			return f.Name
		}

		for _, img := range []opencdc.StructuredData{before, after} {
			v, ok := img[f.Name]

			single := opencdc.StructuredData{}
			if ok {
				single[f.Name] = v
			}

			if !roundTrips(srd, single, []field{f}) {
				return f.Name
			}
		}
	}

	return "(unknown)"
}

// nullForNil types every field whose value in img is nil as null.
func nullForNil(fields []field, img opencdc.StructuredData) {
	for i, f := range fields {
		if v, ok := img[f.Name]; ok && v == nil {
			fields[i].Type = json.RawMessage(avroNull)
		}
	}
}

// mergeRecords merges the fields of the before and after record schemas.
func mergeRecords(name string, before, after []field) (recordSchema, error) {
	fb, fa := fieldMap(before), fieldMap(after)

	names := make([]string, 0, len(fb)+len(fa))
	for n := range fb {
		names = append(names, n)
	}

	for n := range fa {
		if _, ok := fb[n]; !ok {
			names = append(names, n)
		}
	}

	sort.Strings(names) // the extractor orders fields by name too

	out := recordSchema{Name: name, Type: avroRecord}

	for _, n := range names {
		tb, inB := fb[n]
		ta, inA := fa[n]

		switch {
		case inB && inA:
			// guard: merge-both-types tests=TestMergedPayloadSchema
			t, err := mergeTypes(tb, ta, 0)
			if err != nil {
				return recordSchema{}, fmt.Errorf("attribute %q: %w", n, err)
			}

			out.Fields = append(out.Fields, field{Name: n, Type: t})
		default:
			t := ta
			if !inA {
				t = tb
			}

			// Fail closed: a field whose type could not be built is never
			// sent with a nil or partial type.
			// guard: optional-field-error tests=TestMergeRecords_OptionalFieldErrorRefused
			f, err := optionalField(n, t)
			if err != nil {
				return recordSchema{}, fmt.Errorf("attribute %q: %w", n, err)
			}

			out.Fields = append(out.Fields, f)
		}
	}

	return out, nil
}

type recordSchema struct {
	Name   string  `json:"name"`
	Type   string  `json:"type"`
	Fields []field `json:"fields"`
}

type field struct {
	Name    string          `json:"name"`
	Type    json.RawMessage `json:"type"`
	Default *nullDefault    `json:"default,omitempty"`
}

// nullDefault marshals as JSON null, so a field can carry "default": null.
type nullDefault struct{}

func (nullDefault) MarshalJSON() ([]byte, error) { return []byte("null"), nil }

func fieldMap(fs []field) map[string]json.RawMessage {
	m := make(map[string]json.RawMessage, len(fs))
	for _, f := range fs {
		m[f.Name] = f.Type
	}

	return m
}

// optionalField is a field present in only one image: null first in its
// union, so it can default to null in the other.
func optionalField(name string, t json.RawMessage) (field, error) {
	merged, err := mergeTypes(json.RawMessage(avroNull), t, 0)
	if err != nil {
		return field{}, err
	}

	// guard: optional-default-null tests=TestMergedPayloadSchema
	return field{Name: name, Type: merged, Default: &nullDefault{}}, nil
}

// avroRecord is the Avro record type name.
const avroRecord = "record"

// avroNull is the Avro null type, as JSON.
const avroNull = `"null"`

// mergeTypes returns a type that holds every value of a and of b. DynamoDB
// values reach the extractor as null, boolean, double, string, bytes, arrays
// ([]any) and maps (map[string]any), so the members of a and b are those
// unnamed types. A union holds at most one array and one map, so two arrays
// merge into one array of the merged item types, and two maps likewise.
// Members are ordered with null first, then by their JSON text, so the result
// is deterministic.
func mergeTypes(a, b json.RawMessage, depth int) (json.RawMessage, error) {
	// Defensive: every deeper call comes through mergeInto, whose checkDepth
	// refuses a too-deep type before this is reached.
	if depth > maxNestingDepth {
		return nil, errTooDeep()
	}

	ts := typeSet{members: map[string]json.RawMessage{}, depth: depth}

	if err := ts.add(a); err != nil {
		return nil, payloadSchemaError(err)
	}

	if err := ts.add(b); err != nil {
		return nil, payloadSchemaError(err)
	}

	u, err := ts.union()
	if err != nil {
		return nil, payloadSchemaError(err)
	}

	return u, nil
}

func errTooDeep() error {
	return fmt.Errorf("%w: nested more than %d levels deep, DynamoDB's limit", ErrPayloadSchema, maxNestingDepth)
}

// payloadSchemaError makes sure err carries ErrPayloadSchema.
func payloadSchemaError(err error) error {
	if errors.Is(err, ErrPayloadSchema) {
		return err
	}

	return fmt.Errorf("%w: %w", ErrPayloadSchema, err)
}

// checkDepth walks t once and refuses it if it nests deeper than DynamoDB
// allows, without building anything (linear in the size of t).
func checkDepth(t json.RawMessage, depth int) error {
	// guard: merge-depth-bounded tests=TestMergeTypes_DepthLimit|TestMergeRecords_OptionalFieldErrorRefused
	if depth > maxNestingDepth {
		return errTooDeep()
	}

	for _, m := range unionMembers(t) {
		if len(m) == 0 || m[0] != '{' {
			continue
		}

		var obj complexType
		if err := json.Unmarshal(m, &obj); err != nil {
			return payloadSchemaError(err)
		}

		for _, child := range []json.RawMessage{obj.Items, obj.Values} {
			if child == nil {
				continue
			}

			if err := checkDepth(child, depth+1); err != nil {
				return err
			}
		}
	}

	return nil
}

// typeSet collects the members of a union being merged.
type typeSet struct {
	members map[string]json.RawMessage // primitives, by canonical text
	items   json.RawMessage            // the one array's item type, if any
	values  json.RawMessage            // the one map's value type, if any
	depth   int                        // nesting level of this union
}

type complexType struct {
	Type   string          `json:"type"`
	Items  json.RawMessage `json:"items,omitempty"`
	Values json.RawMessage `json:"values,omitempty"`
}

func (ts *typeSet) add(t json.RawMessage) error {
	for _, m := range unionMembers(t) {
		var obj complexType
		if len(m) > 0 && m[0] == '{' {
			if err := json.Unmarshal(m, &obj); err != nil {
				return fmt.Errorf("parse type: %w", err)
			}
		}

		var err error

		switch obj.Type {
		case "array":
			ts.items, err = mergeInto(ts.items, obj.Items, ts.depth+1)
		case "map":
			ts.values, err = mergeInto(ts.values, obj.Values, ts.depth+1)
		case "":
			ts.members[canonical(m)] = m
		default:
			err = fmt.Errorf("unexpected Avro type %q", obj.Type)
		}

		if err != nil {
			return err
		}
	}

	return nil
}

// mergeInto merges t into acc, which may be empty.
func mergeInto(acc, t json.RawMessage, depth int) (json.RawMessage, error) {
	if acc == nil {
		// t is kept as it is, but its depth is checked too.
		if err := checkDepth(t, depth); err != nil {
			return nil, err
		}

		return t, nil
	}

	return mergeTypes(acc, t, depth)
}

func (ts *typeSet) union() (json.RawMessage, error) {
	if ts.items != nil {
		m, err := json.Marshal(complexType{Type: "array", Items: ts.items})
		if err != nil {
			return nil, fmt.Errorf("array type: %w", err)
		}

		ts.members[canonical(m)] = m
	}

	if ts.values != nil {
		m, err := json.Marshal(complexType{Type: "map", Values: ts.values})
		if err != nil {
			return nil, fmt.Errorf("map type: %w", err)
		}

		ts.members[canonical(m)] = m
	}

	keys := make([]string, 0, len(ts.members))
	for k := range ts.members {
		keys = append(keys, k)
	}

	sort.Slice(keys, func(i, j int) bool {
		if keys[i] == avroNull || keys[j] == avroNull {
			return keys[i] == avroNull && keys[j] != avroNull
		}

		return keys[i] < keys[j]
	})

	if len(keys) == 1 {
		return ts.members[keys[0]], nil
	}

	out := make([]json.RawMessage, len(keys))
	for i, k := range keys {
		out[i] = ts.members[k]
	}

	b, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("union type: %w", err)
	}

	return b, nil
}

// unionMembers returns the members of a union, or the type itself.
func unionMembers(t json.RawMessage) []json.RawMessage {
	var list []json.RawMessage
	if len(t) > 0 && t[0] == '[' && json.Unmarshal(t, &list) == nil {
		return list
	}

	return []json.RawMessage{t}
}

func canonical(m json.RawMessage) string {
	var v any
	if json.Unmarshal(m, &v) != nil {
		return string(m)
	}

	b, err := json.Marshal(v)
	if err != nil {
		return string(m)
	}

	return string(b)
}
