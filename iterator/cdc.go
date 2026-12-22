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
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	stypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/conduitio-labs/conduit-connector-dynamodb/position"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"gopkg.in/tomb.v2"
)

type CDCIterator struct {
	// opts decide how attribute values convert.
	opts                   Options
	tableName              string
	partitionKey           string
	sortKey                string
	streamsClient          *dynamodbstreams.Client
	cache                  []recordWithTimestamp
	cacheLock              sync.Mutex
	positionLock           sync.Mutex
	streamArn              string
	tomb                   *tomb.Tomb
	shards                 map[string]*shardProcessor
	lastPosition           position.Position
	discoveryPollingPeriod time.Duration
	recordsPollingPeriod   time.Duration
}

// todo: find a better name for this struct.
type recordWithTimestamp struct {
	Record  stypes.Record
	Time    time.Time
	ShardID string
}

type shardProcessor struct {
	shardID       string
	shardIterator *string
	tomb          *tomb.Tomb
}

func NewCDCIterator(ctx context.Context, tableName string, pKey string, sKey string, client *dynamodbstreams.Client, streamArn string, discoveryPollingPeriod time.Duration, recordsPollingPeriod time.Duration, p position.Position, opts Options) (*CDCIterator, error) {
	c := &CDCIterator{
		opts:                   opts,
		tableName:              tableName,
		partitionKey:           pKey,
		sortKey:                sKey,
		streamsClient:          client,
		streamArn:              streamArn,
		tomb:                   &tomb.Tomb{},
		shards:                 make(map[string]*shardProcessor),
		lastPosition:           p,
		discoveryPollingPeriod: discoveryPollingPeriod,
		recordsPollingPeriod:   recordsPollingPeriod,
	}

	// initialize SequenceNumberMap if it is nil
	if c.lastPosition.SequenceNumberMap == nil {
		c.lastPosition.SequenceNumberMap = make(map[string]string)
	}

	// start listening to changes
	c.tomb, ctx = tomb.WithContext(ctx)
	c.tomb.Go(func() error {
		return c.startCDC(ctx)
	})

	return c, nil
}

func (c *CDCIterator) HasNext(_ context.Context) bool {
	c.cacheLock.Lock()
	defer c.cacheLock.Unlock()
	return len(c.cache) > 0 || !c.tomb.Alive() // if tomb is dead we return true so caller will fetch error with Next
}

func (c *CDCIterator) Next(ctx context.Context) (opencdc.Record, error) {
	c.cacheLock.Lock()
	empty := len(c.cache) == 0
	c.cacheLock.Unlock()
	if empty {
		select {
		case <-c.tomb.Dead():
			return opencdc.Record{}, fmt.Errorf("tomb closed: %w", c.tomb.Err())
		case <-ctx.Done():
			return opencdc.Record{}, ctx.Err()
		default:
			return opencdc.Record{}, sdk.ErrBackoffRetry
		}
	}
	// get the oldest record
	c.cacheLock.Lock()
	recWithTimestamp := c.cache[0]
	c.cache = c.cache[1:]
	c.cacheLock.Unlock()

	return c.getOpenCDCRec(recWithTimestamp)
}

func (c *CDCIterator) Stop() {
	c.tomb.Kill(errors.New("cdc iterator is stopped"))
}

func (c *CDCIterator) startCDC(ctx context.Context) error {
	// start a goroutine to discover shards
	c.tomb.Go(func() error {
		return c.discoverShards(ctx)
	})

	// wait for all shard processors to finish
	err := c.tomb.Wait()
	if err != nil {
		return fmt.Errorf("tomb wait: %w", err)
	}

	return nil
}

func (c *CDCIterator) discoverShards(ctx context.Context) error {
	ticker := time.NewTicker(c.discoveryPollingPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-c.tomb.Dying():
			c.stopAllShards()
			return nil
		case <-ticker.C:
			// discover shards
			err := c.updateShards(ctx)
			if err != nil {
				sdk.Logger(ctx).Error().Err(err).Msg("Failed to update shards")
			}
		case <-ctx.Done():
			c.stopAllShards()
			return ctx.Err()
		}
	}
}

func (c *CDCIterator) updateShards(ctx context.Context) error {
	describeStreamOutput, err := c.streamsClient.DescribeStream(ctx, &dynamodbstreams.DescribeStreamInput{
		StreamArn: aws.String(c.streamArn),
	})
	if err != nil {
		return fmt.Errorf("failed to describe stream: %w", err)
	}

	// determine shards to process
	shardsToProcess := describeStreamOutput.StreamDescription.Shards
	for _, shard := range shardsToProcess {
		shardID := *shard.ShardId
		if _, exists := c.shards[shardID]; !exists {
			// start processing this shard
			c.positionLock.Lock()
			seqNum, ok := c.lastPosition.SequenceNumberMap[shardID]
			c.positionLock.Unlock()
			if !ok {
				seqNum = "" // to use trim horizon, which will start reading from the beginning of the shard.
			}
			shardProcessor, err := c.startShardProcessor(ctx, shard, seqNum)
			if err != nil {
				sdk.Logger(ctx).Error().Err(err).Msgf("Failed to start shard processor for shard %s", shardID)
				continue
			}
			c.shards[shardID] = shardProcessor
		}
	}
	return nil
}

func (c *CDCIterator) startShardProcessor(ctx context.Context, shard stypes.Shard, sequenceNumber string) (*shardProcessor, error) {
	shardID := *shard.ShardId
	var shardIteratorType stypes.ShardIteratorType
	var startingSequenceNumber *string

	if sequenceNumber != "" {
		// this is the shard containing the sequence number
		shardIteratorType = stypes.ShardIteratorTypeAfterSequenceNumber
		startingSequenceNumber = aws.String(sequenceNumber)
	} else {
		// for other shards, use TrimHorizon to read from the beginning
		shardIteratorType = stypes.ShardIteratorTypeTrimHorizon
	}

	input := &dynamodbstreams.GetShardIteratorInput{
		StreamArn:         aws.String(c.streamArn),
		ShardId:           aws.String(shardID),
		ShardIteratorType: shardIteratorType,
		SequenceNumber:    startingSequenceNumber,
	}

	getShardIteratorOutput, err := c.streamsClient.GetShardIterator(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("failed to get shard iterator for shard %s: %w", shardID, err)
	}

	shardProcessor := &shardProcessor{
		shardID:       shardID,
		shardIterator: getShardIteratorOutput.ShardIterator,
		tomb:          &tomb.Tomb{},
	}

	// start processing this shard
	shardProcessor.tomb.Go(func() error {
		return c.processShard(ctx, shardProcessor)
	})

	return shardProcessor, nil
}

func (c *CDCIterator) processShard(ctx context.Context, s *shardProcessor) error {
	defer func() {
		// clenaup the shard from the SequenceNumberMap when shard is closed.
		c.positionLock.Lock()
		delete(c.lastPosition.SequenceNumberMap, s.shardID)
		c.positionLock.Unlock()
	}()

	ticker := time.NewTicker(c.recordsPollingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-c.tomb.Dying():
			return nil
		case <-s.tomb.Dying():
			return nil
		case <-ticker.C:
			out, err := c.streamsClient.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{
				ShardIterator: s.shardIterator,
			})
			if err != nil {
				return fmt.Errorf("error getting records from shard %s: %w", s.shardID, err)
			}
			// process records
			changed := false
			for _, record := range out.Records {
				c.positionLock.Lock()
				afterSnapshot := c.lastPosition.AfterSnapshot
				lastTime := c.lastPosition.Time
				c.positionLock.Unlock()
				if afterSnapshot {
					if record.Dynamodb.ApproximateCreationDateTime != nil && !record.Dynamodb.ApproximateCreationDateTime.After(lastTime) {
						continue
					}
				}
				recWithTimestamp := recordWithTimestamp{
					Record:  record,
					ShardID: s.shardID,
					Time:    *record.Dynamodb.ApproximateCreationDateTime,
				}
				if !changed {
					c.cacheLock.Lock()
					changed = true
				}
				// add to buffer
				c.cache = append(c.cache, recWithTimestamp)
			}
			if changed {
				sort.Slice(c.cache, func(i, j int) bool {
					return c.cache[i].Time.Before(c.cache[j].Time)
				})
				c.cacheLock.Unlock()
			}

			s.shardIterator = out.NextShardIterator
			// check if shard is closed
			if s.shardIterator == nil {
				return nil
			}
		}
	}
}

func (c *CDCIterator) stopAllShards() {
	for _, shard := range c.shards {
		shard.tomb.Kill(nil)
	}
}

func (c *CDCIterator) getRecMap(item map[string]stypes.AttributeValue) (map[string]interface{}, error) {
	out := make(map[string]interface{}, len(item))
	for k, v := range item {
		val, err := c.attrValue(v)
		if err != nil {
			return nil, fieldPath(k, err)
		}
		out[k] = val
	}
	return out, nil
}

// attrValue converts one attribute value. Invariant 6: every value keeps its
// type and digits, or the record is refused with a code.
func (c *CDCIterator) attrValue(v stypes.AttributeValue) (interface{}, error) { //nolint:dupl // different SDK types
	switch v := v.(type) {
	case *stypes.AttributeValueMemberS:
		return v.Value, nil
	case *stypes.AttributeValueMemberN:
		return numberValue(v.Value, c.opts.NumbersAsString)
	case *stypes.AttributeValueMemberB:
		return v.Value, nil
	case *stypes.AttributeValueMemberBOOL:
		return v.Value, nil
	case *stypes.AttributeValueMemberSS:
		return stringSet(v.Value, c.opts)
	case *stypes.AttributeValueMemberNS:
		return numberSet(v.Value, c.opts)
	case *stypes.AttributeValueMemberBS:
		return binarySet(v.Value, c.opts)
	case *stypes.AttributeValueMemberM:
		return c.getRecMap(v.Value)
	case *stypes.AttributeValueMemberL:
		list := make([]interface{}, 0, len(v.Value))
		for i, item := range v.Value {
			val, err := c.attrValue(item)
			if err != nil {
				return nil, fieldPath(fmt.Sprintf("[%d]", i), err)
			}
			list = append(list, val)
		}
		return list, nil
	case *stypes.AttributeValueMemberNULL:
		return nil, nil //nolint:nilnil // a NULL attribute is a nil value
	default:
		// guard: unknown-attribute-refused tests=TestAttrValue_UnknownRefused
		return nil, fmt.Errorf("%w: %T", ErrAttributeTypeUnsupported, v)
	}
}

//nolint:funlen // one statement per record field
func (c *CDCIterator) getOpenCDCRec(recWithTS recordWithTimestamp) (opencdc.Record, error) {
	rec := recWithTS.Record

	newImage, err := c.getRecMap(rec.Dynamodb.NewImage)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("stream record new image: %w", err)
	}
	oldImage, err := c.getRecMap(rec.Dynamodb.OldImage)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("stream record old image: %w", err)
	}
	image := newImage
	if rec.EventName == stypes.OperationTypeRemove {
		image = oldImage
	}
	structuredKey := opencdc.StructuredData{
		c.partitionKey: image[c.partitionKey],
	}
	if c.sortKey != "" {
		structuredKey[c.sortKey] = image[c.sortKey]
	}

	c.positionLock.Lock()
	c.lastPosition.SequenceNumberMap[recWithTS.ShardID] = *rec.Dynamodb.SequenceNumber
	cdcPos, err := c.lastPosition.ToRecordPosition()
	c.positionLock.Unlock()
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("failed to build record's CDC position: %w", err)
	}

	switch rec.EventName {
	case stypes.OperationTypeInsert:
		return sdk.Util.Source.NewRecordCreate(
			cdcPos,
			map[string]string{
				opencdc.MetadataCollection: c.tableName,
			},
			structuredKey,
			opencdc.StructuredData(newImage),
		), nil
	case stypes.OperationTypeModify:
		return sdk.Util.Source.NewRecordUpdate(
			cdcPos,
			map[string]string{
				opencdc.MetadataCollection: c.tableName,
			},
			structuredKey,
			opencdc.StructuredData(oldImage),
			opencdc.StructuredData(newImage),
		), nil
	case stypes.OperationTypeRemove:
		return sdk.Util.Source.NewRecordDelete(
			cdcPos,
			map[string]string{
				opencdc.MetadataCollection: c.tableName,
			},
			structuredKey,
			opencdc.StructuredData(oldImage),
		), nil
	default:
		return opencdc.Record{}, fmt.Errorf("unknown operation name: %s", rec.EventName)
	}
}
