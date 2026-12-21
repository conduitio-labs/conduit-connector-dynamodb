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
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/conduitio-labs/conduit-connector-dynamodb/position"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// SnapshotIterator to iterate through DynamoDB items in a specific table.
type SnapshotIterator struct {
	// numbersAsString passes numbers on as their decimal text.
	numbersAsString  bool
	tableName        string
	partitionKey     string
	sortKey          string
	client           *dynamodb.Client
	lastEvaluatedKey map[string]types.AttributeValue
	items            []map[string]types.AttributeValue
	firstIt          bool
	index            int
	p                position.Position
}

// NewSnapshotIterator initializes a SnapshotIterator starting from the provided position.
func NewSnapshotIterator(tableName string, pKey string, sKey string, client *dynamodb.Client, p position.Position, numbersAsString bool) (*SnapshotIterator, error) {
	return &SnapshotIterator{
		numbersAsString:  numbersAsString,
		tableName:        tableName,
		partitionKey:     pKey,
		sortKey:          sKey,
		client:           client,
		lastEvaluatedKey: nil,
		firstIt:          true,
		p:                p,
	}, nil
}

// refreshPage fetches the next page of items from DynamoDB.
func (s *SnapshotIterator) refreshPage(ctx context.Context) error {
	s.items = nil
	s.index = 0

	scanInput := &dynamodb.ScanInput{
		TableName:         aws.String(s.tableName),
		ExclusiveStartKey: s.lastEvaluatedKey,
	}

	result, err := s.client.Scan(ctx, scanInput)
	if err != nil {
		return fmt.Errorf("could not fetch next page: %w", err)
	}

	s.items = result.Items
	s.lastEvaluatedKey = result.LastEvaluatedKey

	if len(s.items) == 0 {
		return sdk.ErrBackoffRetry
	}

	return nil
}

// HasNext returns true if there are more items to iterate over.
func (s *SnapshotIterator) HasNext(ctx context.Context) bool {
	if s.index < len(s.items) {
		return true
	}
	if s.lastEvaluatedKey != nil || s.firstIt {
		s.firstIt = false
		err := s.refreshPage(ctx)
		if err != nil {
			sdk.Logger(ctx).Error().Err(err).Msg("failed to get the next page of the snapshot, or the table is empty.")
			return false
		}
		return true
	}
	return false
}

// Next returns the next record in the iterator.
func (s *SnapshotIterator) Next(_ context.Context) (opencdc.Record, error) {
	item := s.items[s.index]
	s.index++

	newImage, err := s.getRecMap(item)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("snapshot item: %w", err)
	}
	return s.buildOpenCDCRecord(newImage)
}

func (s *SnapshotIterator) Stop() {
	// nothing to stop
}

func (s *SnapshotIterator) buildOpenCDCRecord(item map[string]interface{}) (opencdc.Record, error) {
	structuredKey := opencdc.StructuredData{
		s.partitionKey: item[s.partitionKey],
	}
	if s.sortKey != "" {
		structuredKey = opencdc.StructuredData{
			s.partitionKey: item[s.partitionKey],
			s.sortKey:      item[s.sortKey],
		}
	}
	pos := position.Position{
		IteratorType: position.TypeSnapshot,
		PartitionKey: keyText(item[s.partitionKey]),
		SortKey:      keyText(item[s.sortKey]),
		Time:         time.Now(),
	}
	recordPos, err := pos.ToRecordPosition()
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("error building snapshot position: %w", err)
	}

	// Create the record
	return sdk.Util.Source.NewRecordSnapshot(
		recordPos,
		map[string]string{
			opencdc.MetadataCollection: s.tableName,
		},
		structuredKey,
		opencdc.StructuredData(item),
	), nil
}

func (s *SnapshotIterator) getRecMap(item map[string]types.AttributeValue) (map[string]interface{}, error) {
	out := make(map[string]interface{}, len(item))
	for k, v := range item {
		val, err := s.attrValue(v)
		if err != nil {
			return nil, fieldPath(k, err)
		}
		out[k] = val
	}
	return out, nil
}

// attrValue converts one attribute value. Invariant 6: every value keeps its
// type and digits, or the record is refused with a code.
func (s *SnapshotIterator) attrValue(v types.AttributeValue) (interface{}, error) { //nolint:dupl // different SDK types
	switch v := v.(type) {
	case *types.AttributeValueMemberS:
		return v.Value, nil
	case *types.AttributeValueMemberN:
		return numberValue(v.Value, s.numbersAsString)
	case *types.AttributeValueMemberB:
		return v.Value, nil
	case *types.AttributeValueMemberBOOL:
		return v.Value, nil
	case *types.AttributeValueMemberSS:
		return stringSet(v.Value), nil
	case *types.AttributeValueMemberNS:
		return numberSet(v.Value, s.numbersAsString)
	case *types.AttributeValueMemberBS:
		return binarySet(v.Value), nil
	case *types.AttributeValueMemberM:
		return s.getRecMap(v.Value)
	case *types.AttributeValueMemberL:
		list := make([]interface{}, 0, len(v.Value))
		for i, item := range v.Value {
			val, err := s.attrValue(item)
			if err != nil {
				return nil, fieldPath(fmt.Sprintf("[%d]", i), err)
			}
			list = append(list, val)
		}
		return list, nil
	case *types.AttributeValueMemberNULL:
		return nil, nil //nolint:nilnil // a NULL attribute is a nil value
	default:
		// guard: unknown-attribute-refused tests=TestAttrValue_UnknownRefused
		return nil, fmt.Errorf("%w: %T", ErrAttributeTypeUnsupported, v)
	}
}
