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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Destination struct {
	sdk.UnimplementedDestination

	config         DestinationConfig
	dynamoDBClient *dynamodb.Client
}

type DestinationConfig struct {
	sdk.DefaultDestinationMiddleware

	Config
}

func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

func (d *Destination) Open(ctx context.Context) error {
	sdk.Logger(ctx).Info().Msg("Opening DynamoDB Source...")

	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(d.config.AWSRegion),
		config.WithCredentialsProvider(aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(d.config.AWSAccessKeyID, d.config.AWSSecretAccessKey, ""))),
	)
	if err != nil {
		return fmt.Errorf("could not load AWS config: %w", err)
	}

	// Set the endpoint if provided for testing
	if d.config.AWSURL != "" {
		d.dynamoDBClient = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
			o.EndpointResolverV2 = staticResolver{
				BaseURL: d.config.AWSURL,
			}
		})
	} else {
		d.dynamoDBClient = dynamodb.NewFromConfig(cfg)
	}

	return nil
}

func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	for i, record := range records {
		var err error
		switch record.Operation {
		case opencdc.OperationCreate, opencdc.OperationSnapshot, opencdc.OperationUpdate:
			err = d.handleInsert(ctx, record)
		case opencdc.OperationDelete:
			err = d.handleDelete(ctx, record)
		default:
			return i, fmt.Errorf("invalid operation %q", record.Operation)
		}
		if err != nil {
			return i, err
		}
	}
	return len(records), nil
}

// handleInsert inserts/updates an item into the DynamoDB table.
func (d *Destination) handleInsert(ctx context.Context, record opencdc.Record) error {
	item, err := recordToDynamoDBItem(record)
	if err != nil {
		return fmt.Errorf("failed to convert record to DynamoDB item: %w", err)
	}

	input := &dynamodb.PutItemInput{
		TableName: aws.String(d.config.Table),
		Item:      item,
	}

	_, err = d.dynamoDBClient.PutItem(ctx, input)
	if err != nil {
		return fmt.Errorf("failed to put item into DynamoDB: %w", err)
	}
	return nil
}

// handleDelete deletes an item from the DynamoDB table.
func (d *Destination) handleDelete(ctx context.Context, record opencdc.Record) error {
	key, err := extractKey(record)
	if err != nil {
		return fmt.Errorf("failed to extract key from record: %w", err)
	}

	input := &dynamodb.DeleteItemInput{
		TableName: aws.String(d.config.Table),
		Key:       key,
	}

	_, err = d.dynamoDBClient.DeleteItem(ctx, input)
	if err != nil {
		return fmt.Errorf("failed to delete item from DynamoDB: %w", err)
	}
	return nil
}

func extractKey(record opencdc.Record) (map[string]types.AttributeValue, error) {
	keyData, ok := record.Key.(opencdc.StructuredData)
	if !ok {
		return nil, fmt.Errorf("record key is not structured data")
	}

	key := make(map[string]types.AttributeValue)
	for k, v := range keyData {
		attrValue, err := convertToAttributeValue(v)
		if err != nil {
			return nil, fmt.Errorf("failed to convert key field %s: %w", k, err)
		}
		key[k] = attrValue
	}
	return key, nil
}

// ErrAbsentMetadata is returned for a record whose dynamodb.after.absent
// metadata is not a JSON array of attribute names.
var ErrAbsentMetadata = errors.New("dynamodb.destination.absent_metadata_invalid")

// ErrAbsentMetadataStale is returned for a record whose dynamodb.after.absent
// list names an attribute that is not in the payload. From this connector's
// source a listed attribute is always in the payload (as nil), so a missing
// one means a processor renamed, moved or dropped it without updating the
// list, and the nil it left under another name would be written as NULL.
var ErrAbsentMetadataStale = errors.New("dynamodb.destination.absent_metadata_stale")

// absentAfter returns the attributes the source marked absent from the after
// image (MetadataAbsentAfter). A record without the key, such as one from
// another source, has none: every nil it holds is written as NULL.
func absentAfter(md opencdc.Metadata) (map[string]struct{}, error) {
	raw, ok := md[MetadataAbsentAfter]
	if !ok {
		return map[string]struct{}{}, nil
	}

	var names []string
	if err := json.Unmarshal([]byte(raw), &names); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAbsentMetadata, err)
	}

	out := make(map[string]struct{}, len(names))
	for _, n := range names {
		out[n] = struct{}{}
	}

	return out, nil
}

// staleAbsent returns the first listed attribute (in name order) missing from
// the payload, or "".
func staleAbsent(absent map[string]struct{}, data opencdc.StructuredData) string {
	names := make([]string, 0, len(absent))
	for n := range absent {
		if _, ok := data[n]; !ok {
			names = append(names, n)
		}
	}

	if len(names) == 0 {
		return ""
	}

	sort.Strings(names)

	return names[0]
}

// recordToDynamoDBItem converts an opencdc.Record to a DynamoDB attribute value map.
func recordToDynamoDBItem(record opencdc.Record) (map[string]types.AttributeValue, error) {
	// ensure the payload is structured data
	data, ok := record.Payload.After.(opencdc.StructuredData)
	if !ok {
		return nil, fmt.Errorf("record payload is not structured data")
	}

	absent, err := absentAfter(record.Metadata)
	if err != nil {
		return nil, err
	}

	// Fail closed on a stale list instead of writing NULL for a renamed
	// attribute.
	// guard: absent-metadata-stale tests=TestRecordToItem_AbsentAndNull|TestRecordToItem_RenamedAbsentAttributeRefused
	if n := staleAbsent(absent, data); n != "" {
		return nil, fmt.Errorf("%w: attribute %q is listed in %s but not in the payload; a processor renamed, moved "+
			"or dropped it without updating the metadata. Update or drop %s in that processor, or set "+
			"sdk.schema.extract.payload.enabled: false on the source", ErrAbsentMetadataStale, n,
			MetadataAbsentAfter, MetadataAbsentAfter)
	}

	// Convert the structured data to a DynamoDB attribute value map
	item := make(map[string]types.AttributeValue)
	for k, v := range data {
		// An attribute the source marked absent from the after image (an
		// update removed it) decodes as nil; PutItem replaces the whole item,
		// so leaving it out removes it, as in the source table. Any other nil
		// is a DynamoDB NULL and is written as NULL.
		// guard: absent-attribute-omitted tests=TestDynamoToDynamo_UpdatesMatchSource|TestRecordToItem_AbsentAndNull
		if _, ok := absent[k]; ok && v == nil {
			continue
		}

		attrValue, err := convertToAttributeValue(v)
		if err != nil {
			return nil, fmt.Errorf("failed to convert field %s: %w", k, err)
		}
		item[k] = attrValue
	}
	return item, nil
}

// ErrNumberNotRepresentable is the code of a record that holds a float
// DynamoDB cannot store exactly: NaN, an infinity, or a value outside
// DynamoDB's number range (magnitude from 1E-130 to below 1E+126).
var ErrNumberNotRepresentable = errors.New("dynamodb.destination.number_not_representable")

// numberAttribute renders a float as a DynamoDB number with the shortest
// decimal that reads back as the same float (strconv precision -1), so no
// digit is lost or invented. Invariant 6: a value DynamoDB cannot hold
// exactly is refused, never rounded. The error names neither the value nor
// the record's data; the caller adds the field path.
//
// The 'f' format (plain decimal, no exponent) is what AWS's own marshaller
// sends: aws-sdk-go-v2/feature/dynamodb/attributevalue encode.go:768,
// strconv.FormatFloat(f, 'f', -1, bitSize). The range is DynamoDB's
// documented number range (1E-130 to 9.99...E+125), which DynamoDB Local
// enforces too. -0 is stored as 0: DynamoDB has no negative zero.
func numberAttribute(f float64, bitSize int) (types.AttributeValue, error) {
	// guard: number-range tests=TestConvertToAttributeValue_FloatsRefused
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, fmt.Errorf("%w: NaN and infinities are not DynamoDB numbers", ErrNumberNotRepresentable)
	}

	if a := math.Abs(f); a != 0 && (a < 1e-130 || a >= 1e126) {
		return nil, fmt.Errorf("%w: the magnitude is outside DynamoDB's number range (1E-130 to below 1E+126)",
			ErrNumberNotRepresentable)
	}

	return &types.AttributeValueMemberN{Value: strconv.FormatFloat(f, 'f', -1, bitSize)}, nil
}

// convertToAttributeValue converts interface{} to a DynamoDB AttributeValue.
func convertToAttributeValue(value interface{}) (types.AttributeValue, error) {
	switch v := value.(type) {
	case string:
		return &types.AttributeValueMemberS{Value: v}, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", v)}, nil
	// guard: exact-float tests=TestConvertToAttributeValue_FloatsExact
	case float32:
		return numberAttribute(float64(v), 32)
	case float64:
		return numberAttribute(v, 64)
	case bool:
		return &types.AttributeValueMemberBOOL{Value: v}, nil
	case []byte:
		return &types.AttributeValueMemberB{Value: v}, nil
	case []interface{}:
		listAttr := make([]types.AttributeValue, len(v))
		for i, item := range v {
			attrValue, err := convertToAttributeValue(item)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
			listAttr[i] = attrValue
		}
		return &types.AttributeValueMemberL{Value: listAttr}, nil
	case nil:
		// A DynamoDB NULL. It used to be refused ("unsupported attribute
		// value type: <nil>"), so an item holding NULL stopped the pipeline.
		return &types.AttributeValueMemberNULL{Value: true}, nil
	case map[string]interface{}:
		mapAttr := make(map[string]types.AttributeValue)
		for key, val := range v {
			attrValue, err := convertToAttributeValue(val)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", key, err)
			}
			mapAttr[key] = attrValue
		}
		return &types.AttributeValueMemberM{Value: mapAttr}, nil
	default:
		return nil, fmt.Errorf("unsupported attribute value type: %T", v)
	}
}

func (d *Destination) Teardown(ctx context.Context) error {
	sdk.Logger(ctx).Info().Msg("Tearing down DynamoDB Destination...")
	return nil
}
