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
	"errors"
	"math"
	"os"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/matryer/is"
)

func TestDestination_WriteAndDelete(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	client, cfg := prepareDestinationIntegrationTest(ctx, t)
	dest := &Destination{}
	defer func() {
		err := dest.Teardown(ctx)
		is.NoErr(err)
	}()
	err := sdk.Util.ParseConfig(ctx, cfg, dest.Config(), Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = dest.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}

	records := []opencdc.Record{
		{
			Position:  nil,
			Operation: opencdc.OperationCreate,
			Key: opencdc.StructuredData{
				"pkey": "testkey",
				"skey": 1,
			},
			Payload: opencdc.Change{
				After: opencdc.StructuredData{
					"pkey": "testkey",
					"skey": 1,
					"val":  "hello1",
				},
			},
		},
		{
			Position:  nil,
			Operation: opencdc.OperationCreate,
			Key: opencdc.StructuredData{
				"pkey": "testkey",
				"skey": 2,
			},
			Payload: opencdc.Change{
				After: opencdc.StructuredData{
					"pkey": "testkey",
					"skey": 2,
					"val":  "hello2",
				},
			},
		},
	}

	_, err = dest.Write(ctx, records)
	is.NoErr(err)

	// Check that record exists
	input := &dynamodb.GetItemInput{
		TableName: aws.String(cfg["table"]),
		Key: map[string]types.AttributeValue{
			"pkey": &types.AttributeValueMemberS{Value: "testkey"},
			"skey": &types.AttributeValueMemberN{Value: "1"},
		},
	}
	// first record
	out, err := client.GetItem(ctx, input)
	is.NoErr(err)
	is.True(out.Item != nil)
	is.Equal(out.Item["val"].(*types.AttributeValueMemberS).Value, "hello1")
	// second record
	input.Key["skey"] = &types.AttributeValueMemberN{Value: "2"}
	out2, err := client.GetItem(ctx, input)
	is.NoErr(err)
	is.True(out2.Item != nil)
	is.Equal(out2.Item["val"].(*types.AttributeValueMemberS).Value, "hello2")

	// Now test delete
	records[1].Operation = opencdc.OperationDelete
	_, err = dest.Write(ctx, []opencdc.Record{records[1]}) // delete the second record
	is.NoErr(err)

	out, err = client.GetItem(ctx, input) // make sure second record is deleted
	is.NoErr(err)
	is.True(len(out.Item) == 0) // deleted
}

func prepareDestinationIntegrationTest(ctx context.Context, t *testing.T) (*dynamodb.Client, map[string]string) {
	t.Helper()
	// default params, connects to DynamoDB docker instance.
	cfg := map[string]string{
		ConfigAwsAccessKeyID:     "test",
		ConfigAwsSecretAccessKey: "test",
		ConfigAwsRegion:          "us-east-1",
		ConfigAwsURL:             "http://localhost:4566", // docker url
	}

	awsAccessKeyID := os.Getenv("AWS_ACCESS_KEY_ID")
	awsSecretAccessKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	awsRegion := os.Getenv("AWS_REGION")
	if awsRegion != "" && awsAccessKeyID != "" && awsSecretAccessKey != "" {
		cfg = map[string]string{
			ConfigAwsAccessKeyID:     awsAccessKeyID,
			ConfigAwsSecretAccessKey: awsSecretAccessKey,
			ConfigAwsRegion:          awsRegion,
			ConfigAwsURL:             "", // empty, so real AWS DynamoDB will be used instead.
		}
	}

	client, err := newDynamoClients(ctx, cfg)
	if err != nil {
		t.Fatalf("could not create dynamoDB clients: %v", err)
	}

	table := "conduit-dynamodb-destination-test-" + uuid.NewString()
	cfg[ConfigTable] = table

	// create table
	err = createTable(ctx, client, table, PartitionKey, SortKey)
	if err != nil {
		t.Fatalf("could not create dynamoDB table: %v", err)
	}

	t.Cleanup(func() {
		err := deleteTable(ctx, client, table)
		if err != nil {
			t.Logf("failed to delete the table: %v", err)
		}
	})

	return client, cfg
}

// Floats reach DynamoDB with every digit: a value read back is the value
// written (1e-7 used to be stored as 0), including the ends of DynamoDB's
// number range.
func TestDestination_FloatsRoundTrip(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	client, cfg := prepareDestinationIntegrationTest(ctx, t)
	dest := &Destination{}
	defer func() { is.NoErr(dest.Teardown(ctx)) }()

	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, dest.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(dest.Open(ctx))

	vals := []float64{1e-7, 0.1234567, 123456.78901234, -2.5e-100, 1234567, 9.87654321e-130, 1e125}
	for i, v := range vals {
		_, err := dest.Write(ctx, []opencdc.Record{{
			Operation: opencdc.OperationCreate,
			Key:       opencdc.StructuredData{"pkey": "floats", "skey": i},
			Payload:   opencdc.Change{After: opencdc.StructuredData{"pkey": "floats", "skey": i, "v": v}},
		}})
		is.NoErr(err)

		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(cfg["table"]),
			Key: map[string]types.AttributeValue{
				"pkey": &types.AttributeValueMemberS{Value: "floats"},
				"skey": &types.AttributeValueMemberN{Value: strconv.Itoa(i)},
			},
		})
		is.NoErr(err)

		got, err := strconv.ParseFloat(out.Item["v"].(*types.AttributeValueMemberN).Value, 64)
		is.NoErr(err)
		if got != v {
			t.Errorf("wrote %v, DynamoDB holds %v", v, got)
		}
	}
}

// A float key addresses its own item: 1e-7 used to be written as 0, so a
// create keyed 1e-7 wrote the item keyed 0 and a delete keyed 1e-7 deleted it.
func TestDestination_FloatKey(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	client, cfg := prepareDestinationIntegrationTest(ctx, t)
	dest := &Destination{}
	defer func() { is.NoErr(dest.Teardown(ctx)) }()

	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, dest.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(dest.Open(ctx))

	rec := func(op opencdc.Operation, skey any, v string) opencdc.Record {
		return opencdc.Record{
			Operation: op,
			Key:       opencdc.StructuredData{"pkey": "fk", "skey": skey},
			Payload:   opencdc.Change{After: opencdc.StructuredData{"pkey": "fk", "skey": skey, "v": v}},
		}
	}

	_, err := dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, 0, "zero"), rec(opencdc.OperationCreate, 1e-7, "tiny")})
	is.NoErr(err)

	_, err = dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationDelete, 1e-7, "")})
	is.NoErr(err)

	get := func(skey string) map[string]types.AttributeValue {
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(cfg["table"]),
			Key: map[string]types.AttributeValue{
				"pkey": &types.AttributeValueMemberS{Value: "fk"},
				"skey": &types.AttributeValueMemberN{Value: skey},
			},
		})
		is.NoErr(err)

		return out.Item
	}

	if item := get("0"); item == nil || item["v"].(*types.AttributeValueMemberS).Value != "zero" {
		t.Fatalf("the item keyed 0 was changed or deleted by records keyed 1e-7: %v", item)
	}

	if item := get("0.0000001"); len(item) != 0 {
		t.Fatalf("the item keyed 1e-7 is still there after its delete: %v", item)
	}
}

// Write acknowledges exactly the records before a refused one: for [good,
// NaN, good] it reports 1 written, returns the code, and does not write the
// third record.
func TestDestination_RefusalAcksThePrefix(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	client, cfg := prepareDestinationIntegrationTest(ctx, t)
	dest := &Destination{}
	defer func() { is.NoErr(dest.Teardown(ctx)) }()

	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, dest.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(dest.Open(ctx))

	recs := make([]opencdc.Record, 3)
	for i, v := range []float64{1.5, math.NaN(), 2.5} {
		recs[i] = opencdc.Record{
			Operation: opencdc.OperationCreate,
			Key:       opencdc.StructuredData{"pkey": "ack", "skey": i},
			Payload:   opencdc.Change{After: opencdc.StructuredData{"pkey": "ack", "skey": i, "v": v}},
		}
	}

	n, err := dest.Write(ctx, recs)
	is.Equal(n, 1)
	is.True(errors.Is(err, ErrNumberNotRepresentable))

	out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(cfg["table"]),
		Key: map[string]types.AttributeValue{
			"pkey": &types.AttributeValueMemberS{Value: "ack"},
			"skey": &types.AttributeValueMemberN{Value: "2"},
		},
	})
	is.NoErr(err)
	is.Equal(len(out.Item), 0) // the record after the refused one was not written
}
