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
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	stypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/conduitio-labs/conduit-connector-dynamodb/position"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"gopkg.in/tomb.v2"
)

// TestCDCIterator_NextWhileShardAppends reads the cache through Next while a
// shard processor appends to it. Run with -race: Next used to read len(c.cache)
// without cacheLock.
func TestCDCIterator_NextWhileShardAppends(t *testing.T) {
	is := is.New(t)
	c := &CDCIterator{
		tableName:    "t",
		partitionKey: "id",
		tomb:         &tomb.Tomb{},
		lastPosition: position.Position{SequenceNumberMap: map[string]string{}},
	}
	const total = 200
	go func() {
		for i := 0; i < total; i++ {
			rec := stypes.Record{
				EventName: stypes.OperationTypeInsert,
				Dynamodb: &stypes.StreamRecord{
					NewImage:                    map[string]stypes.AttributeValue{"id": &stypes.AttributeValueMemberS{Value: "a"}},
					SequenceNumber:              aws.String("1"),
					ApproximateCreationDateTime: aws.Time(time.Now()),
				},
			}
			c.cacheLock.Lock()
			c.cache = append(c.cache, recordWithTimestamp{Record: rec, ShardID: "s"})
			c.cacheLock.Unlock()
		}
	}()

	got := 0
	deadline := time.Now().Add(10 * time.Second)
	for got < total && time.Now().Before(deadline) {
		_, err := c.Next(context.Background())
		switch {
		case err == nil:
			got++
		case errors.Is(err, sdk.ErrBackoffRetry):
		default:
			t.Fatal(err)
		}
	}
	is.Equal(got, total)
}
