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
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/conduitio-labs/conduit-connector-dynamodb/iterator"
	"github.com/conduitio-labs/conduit-connector-dynamodb/position"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-commons/schema/avro"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/google/uuid"
	"github.com/matryer/is"
)

var (
	PartitionKey                 = "pkey"
	SortKey                      = "skey"
	ConfigTable                  = "table"
	ConfigAwsAccessKeyID         = "aws.accessKeyId"
	ConfigAwsRegion              = "aws.region"
	ConfigAwsSecretAccessKey     = "aws.secretAccessKey"
	ConfigAwsURL                 = "aws.url"
	ConfigDiscoveryPollingPeriod = "discoveryPollingPeriod"
	ConfigRecordsPollingPeriod   = "recordsPollingPeriod"
	ConfigSkipSnapshot           = "skipSnapshot"
)

// Records is a slice of opencdc.Record, that can be sorted by the sort key under record.Key["skey"].
type Records []opencdc.Record

// Implementing the sort interface.
func (r Records) Len() int {
	return len(r)
}

func (r Records) Less(i, j int) bool {
	// Ensure that both records have a sort key
	sortKeyI, okI := r[i].Key.(opencdc.StructuredData)[SortKey].(float64)
	sortKeyJ, okJ := r[j].Key.(opencdc.StructuredData)[SortKey].(float64)

	// If either key is not present or not a number
	if !okI || !okJ {
		return false
	}

	// Compare the sort key values
	return sortKeyI < sortKeyJ
}

func (r Records) Swap(i, j int) {
	r[i], r[j] = r[j], r[i]
}

func TestSource_SuccessfulSnapshot(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)

	testTable := cfg[ConfigTable]
	source := &Source{}
	defer func() {
		err := source.Teardown(ctx)
		is.NoErr(err)
	}()
	err := sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	// insert 5 rows
	err = insertRecord(ctx, client, testTable, 0, 5)
	is.NoErr(err)

	err = source.Open(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}

	var got Records
	timeoutCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		rec, err := source.Read(timeoutCtx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			break
		}
		is.NoErr(err)
		got = append(got, rec)
	}
	is.True(got != nil)
	is.Equal(5, got.Len())
	// sort the records then assert the values.
	sort.Sort(got)
	for i, rec := range got {
		is.Equal(rec.Payload.After, opencdc.StructuredData{PartitionKey: fmt.Sprintf("pkey%d", i), SortKey: float64(i)})
	}
}

func TestSource_SnapshotRestart(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)
	testTable := cfg[ConfigTable]
	source := &Source{}
	defer func() {
		err := source.Teardown(ctx)
		is.NoErr(err)
	}()

	err := sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	// add rows
	err = insertRecord(ctx, client, testTable, 0, 6)
	is.NoErr(err)

	// set a non nil position
	pos := position.Position{
		IteratorType: position.TypeSnapshot,
		PartitionKey: "pkey2",
		SortKey:      "2",
	}
	recPos, err := pos.ToRecordPosition()
	is.NoErr(err)
	err = source.Open(ctx, recPos)
	is.NoErr(err)

	var got Records
	for i := 0; i < 6; i++ {
		rec, err := source.Read(ctx)
		is.NoErr(err)
		got = append(got, rec)
	}
	// if the read records are five, then the snapshot started again successfully, from nil position
	is.True(got != nil)
	is.Equal(6, got.Len())
}

func TestSource_EmptyTable(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)
	testTable := cfg[ConfigTable]

	source := &Source{}
	defer func() {
		err := source.Teardown(ctx)
		is.NoErr(err)
	}()

	err := sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = source.Open(ctx, nil)
	is.NoErr(err)

	_, err = source.Read(ctx)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))
	time.Sleep(1 * time.Second)

	// test CDC after an empty snapshot.
	err = insertRecord(ctx, client, testTable, 0, 1)
	is.NoErr(err)

	timeoutCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		rec, err := source.Read(timeoutCtx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			continue
		}
		is.NoErr(err)
		is.Equal(rec.Payload.After, opencdc.StructuredData{PartitionKey: "pkey0", SortKey: 0.0})
		is.Equal(rec.Operation, opencdc.OperationCreate)
		break
	}
}

func TestSource_NonExistentTable(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	_, cfg := prepareSourceIntegrationTest(ctx, t)
	// set the table name to a unique uuid, so it doesn't exist.
	cfg[ConfigTable] = uuid.NewString()

	source := &Source{}
	defer func() {
		err := source.Teardown(ctx)
		is.NoErr(err)
	}()

	err := sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	// table existence check at "Open"
	err = source.Open(ctx, nil)
	is.True(err != nil)
}

func TestSource_CDC(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)
	//
	testTable := cfg[ConfigTable]
	source := &Source{}
	defer func() {
		err := source.Teardown(ctx)
		is.NoErr(err)
	}()

	err := sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	// add rows
	err = insertRecord(ctx, client, testTable, 1, 2)
	is.NoErr(err)

	err = source.Open(ctx, nil)
	is.NoErr(err)

	// snapshot, one record
	rec, err := source.Read(ctx)
	is.NoErr(err)
	is.Equal(rec.Payload.After, opencdc.StructuredData{PartitionKey: "pkey1", SortKey: 1.0})

	time.Sleep(1 * time.Second)
	// add a row, will be captured by CDC
	err = insertRecord(ctx, client, testTable, 2, 3)
	is.NoErr(err)

	// update the latest row, will be captured by CDC
	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(testTable),
		Key: map[string]types.AttributeValue{
			PartitionKey: &types.AttributeValueMemberS{Value: "pkey1"}, // partition key
			SortKey:      &types.AttributeValueMemberN{Value: "1"},     // sort key
		},
		UpdateExpression: aws.String("SET #attr = :newValue"),
		ExpressionAttributeNames: map[string]string{
			"#attr": "data", // alias 'data' to avoid reserved keyword error
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":newValue": &types.AttributeValueMemberS{Value: "newValue"}, // the new value
		},
	})
	is.NoErr(err)

	// delete the latest row, will be captured by CDC
	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(testTable),
		Key: map[string]types.AttributeValue{
			PartitionKey: &types.AttributeValueMemberS{Value: "pkey2"},
			SortKey:      &types.AttributeValueMemberN{Value: "2"},
		},
	})
	is.NoErr(err)

	// cdc
	i := 0
	timeoutCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		rec2, err := source.Read(timeoutCtx)
		if err == nil {
			switch i {
			case 0:
				is.True(rec2.Operation == opencdc.OperationCreate)
				is.Equal(rec2.Payload.After, opencdc.StructuredData{PartitionKey: "pkey2", SortKey: 2.0})
			case 1:
				is.True(rec2.Operation == opencdc.OperationUpdate)
				is.Equal(rec2.Payload.After, opencdc.StructuredData{"data": "newValue", PartitionKey: "pkey1", SortKey: 1.0})
			case 2:
				is.True(rec2.Operation == opencdc.OperationDelete)
				is.Equal(rec2.Payload.Before, opencdc.StructuredData{PartitionKey: "pkey2", SortKey: 2.0})
			}
			i++
		}
		if i == 3 {
			break
		}
	}
}

func prepareSourceIntegrationTest(ctx context.Context, t *testing.T) (*dynamodb.Client, map[string]string) {
	t.Helper()

	// default params, connects to DynamoDB docker instance.
	cfg := map[string]string{
		ConfigAwsAccessKeyID:         "test",
		ConfigAwsSecretAccessKey:     "test",
		ConfigAwsRegion:              "us-east-1",
		ConfigDiscoveryPollingPeriod: "5s",
		ConfigRecordsPollingPeriod:   "1s",
		ConfigAwsURL:                 "http://localhost:4566", // docker url
	}

	awsAccessKeyID := os.Getenv("AWS_ACCESS_KEY_ID")
	awsSecretAccessKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	awsRegion := os.Getenv("AWS_REGION")
	if awsRegion != "" && awsAccessKeyID != "" && awsSecretAccessKey != "" {
		cfg = map[string]string{
			ConfigAwsAccessKeyID:         awsAccessKeyID,
			ConfigAwsSecretAccessKey:     awsSecretAccessKey,
			ConfigAwsRegion:              awsRegion,
			ConfigDiscoveryPollingPeriod: "5s",
			ConfigRecordsPollingPeriod:   "1s",
			ConfigAwsURL:                 "", // empty, so real AWS DynamoDB will be used instead.
		}
	}

	client, err := newDynamoClients(ctx, cfg)
	if err != nil {
		t.Fatalf("could not create dynamoDB clients: %v", err)
	}

	table := "conduit-dynamodb-source-test-" + uuid.NewString()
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

func newDynamoClients(ctx context.Context, cfg map[string]string) (*dynamodb.Client, error) {
	clientCfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(cfg[ConfigAwsRegion]),
		config.WithCredentialsProvider(aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(cfg[ConfigAwsAccessKeyID], cfg[ConfigAwsSecretAccessKey], ""))),
	)
	if err != nil {
		return nil, fmt.Errorf("error creating AWS session: %w", err)
	}

	var dynamoDBClient *dynamodb.Client
	if cfg[ConfigAwsURL] != "" {
		dynamoDBClient = dynamodb.NewFromConfig(clientCfg, func(o *dynamodb.Options) {
			o.EndpointResolverV2 = staticResolver{
				BaseURL: cfg[ConfigAwsURL],
			}
		})
	} else {
		dynamoDBClient = dynamodb.NewFromConfig(clientCfg)
	}
	return dynamoDBClient, nil
}

func insertRecord(ctx context.Context, client *dynamodb.Client, tableName string, from int, to int) error {
	for i := 0; i < to-from; i++ {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String(tableName),
			Item: map[string]types.AttributeValue{
				PartitionKey: &types.AttributeValueMemberS{Value: fmt.Sprintf("pkey%d", from+i)},
				SortKey:      &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", from+i)},
			},
		})
		if err != nil {
			return fmt.Errorf("error inserting record: %w", err)
		}
	}
	return nil
}

func createTable(ctx context.Context, client *dynamodb.Client, tableName string, partitionKey string, sortKey string) error {
	// Define the table schema with additional attributes
	input := &dynamodb.CreateTableInput{
		TableName: aws.String(tableName),
		AttributeDefinitions: []types.AttributeDefinition{
			{
				AttributeName: aws.String(partitionKey),   // Partition key
				AttributeType: types.ScalarAttributeTypeS, // String
			},
			{
				AttributeName: aws.String(sortKey),        // Sort key
				AttributeType: types.ScalarAttributeTypeN, // number
			},
		},
		KeySchema: []types.KeySchemaElement{
			{
				AttributeName: aws.String(partitionKey), // Partition key
				KeyType:       types.KeyTypeHash,
			},
			{
				AttributeName: aws.String(sortKey), // Sort key
				KeyType:       types.KeyTypeRange,
			},
		},
		ProvisionedThroughput: &types.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(5),
			WriteCapacityUnits: aws.Int64(5),
		},
	}

	// Create the table
	_, err := client.CreateTable(ctx, input)
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	// Loop to wait for the table to become active
	for {
		output, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{
			TableName: aws.String(tableName),
		})
		if err != nil {
			return fmt.Errorf("failed to describe table: %w", err)
		}

		// Check the table status
		if output.Table.TableStatus == types.TableStatusActive {
			fmt.Printf("Table %s is now active.\n", tableName)
			break
		}

		fmt.Printf("Table %s status: %s. Waiting...\n", tableName, output.Table.TableStatus)
		time.Sleep(5 * time.Second) // Wait before checking again
	}

	return nil
}

func deleteTable(ctx context.Context, client *dynamodb.Client, tableName string) error {
	// Create the input for the DeleteTable call
	input := &dynamodb.DeleteTableInput{
		TableName: aws.String(tableName),
	}

	// Delete the table
	_, err := client.DeleteTable(ctx, input)
	if err != nil {
		return fmt.Errorf("failed to delete table: %w", err)
	}

	return nil
}

// TestSource_NumbersKeepTheirType is the regression test for the source
// passing DynamoDB numbers on as strings, so a DynamoDB-to-DynamoDB pipeline
// wrote N attributes as S. Numbers arrive as float64 with the same value,
// sets as lists, and a number with more digits than a float64 holds stops
// the source with a code instead of being rounded.
func TestSource_NumbersKeepTheirType(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)

	put := func(pkey string, extra map[string]types.AttributeValue) {
		item := map[string]types.AttributeValue{
			PartitionKey: &types.AttributeValueMemberS{Value: pkey},
			SortKey:      &types.AttributeValueMemberN{Value: "1"},
		}
		for k, v := range extra {
			item[k] = v
		}
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(cfg[ConfigTable]), Item: item})
		is.NoErr(err)
	}

	put("typed", map[string]types.AttributeValue{
		"dec": &types.AttributeValueMemberN{Value: "123456.78901234"},
		"int": &types.AttributeValueMemberN{Value: "42"},
		"ns":  &types.AttributeValueMemberNS{Value: []string{"1", "2.5"}},
		"ss":  &types.AttributeValueMemberSS{Value: []string{"a", "b"}},
		"m":   &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"x": &types.AttributeValueMemberN{Value: "1.5"}}},
	})

	setsCfg := map[string]string{}
	for k, v := range cfg {
		setsCfg[k] = v
	}
	setsCfg["sets.asList"] = "true"

	source := &Source{}
	defer func() { is.NoErr(source.Teardown(ctx)) }()
	is.NoErr(sdk.Util.ParseConfig(ctx, setsCfg, source.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(source.Open(ctx, nil))

	rec, err := source.Read(ctx)
	is.NoErr(err)

	got := rec.Payload.After.(opencdc.StructuredData)
	is.Equal(got["dec"], 123456.78901234)
	is.Equal(got["int"], 42.0)
	is.Equal(got[SortKey], 1.0)
	is.Equal(got["m"], map[string]any{"x": 1.5})

	ss, _ := got["ss"].([]any)
	is.Equal(got["ns"], []any{1.0, 2.5})
	is.Equal(len(ss), 2)
	is.NoErr(source.Teardown(ctx))

	// A 38-digit number does not fit: the source stops with the code.
	put("typed", map[string]types.AttributeValue{"big": &types.AttributeValueMemberN{Value: "12345678901234567890123456789012345678"}})

	source2 := &Source{}
	defer func() { is.NoErr(source2.Teardown(ctx)) }()
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, source2.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(source2.Open(ctx, nil))

	_, err = source2.Read(ctx)
	is.True(errors.Is(err, iterator.ErrNumberNotRepresentable))
}

// openSource opens a source on cfg, read from the start.
func openSource(ctx context.Context, t *testing.T, cfg map[string]string) *Source {
	t.Helper()

	is := is.New(t)
	source := &Source{}
	t.Cleanup(func() { _ = source.Teardown(context.Background()) }) //nolint:contextcheck // ctx may be canceled by then
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(source.Open(ctx, nil))

	return source
}

// TestSource_NumberUpdateKeepsItsType: an attribute updated from 10 to 10.5
// arrives as a float64 both times, so the schema extracted from the first
// record encodes the second. Before, 10 arrived as an int64 and 10.5 as a
// float64, and the second record did not fit the first one's schema.
func TestSource_NumberUpdateKeepsItsType(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)

	key := map[string]types.AttributeValue{
		PartitionKey: &types.AttributeValueMemberS{Value: "pkey1"},
		SortKey:      &types.AttributeValueMemberN{Value: "1"},
	}
	item := map[string]types.AttributeValue{"v": &types.AttributeValueMemberN{Value: "10"}}
	for k, v := range key {
		item[k] = v
	}

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(cfg[ConfigTable]), Item: item})
	is.NoErr(err)

	source := openSource(ctx, t, cfg)

	snap, err := source.Read(ctx)
	is.NoErr(err)

	time.Sleep(time.Second)

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                 aws.String(cfg[ConfigTable]),
		Key:                       key,
		UpdateExpression:          aws.String("SET v = :v"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":v": &types.AttributeValueMemberN{Value: "10.5"}},
	})
	is.NoErr(err)

	readCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	var upd opencdc.Record
	for {
		upd, err = source.Read(readCtx)
		if err == nil || readCtx.Err() != nil {
			break
		}
	}
	is.NoErr(err)

	before := snap.Payload.After.(opencdc.StructuredData)
	after := upd.Payload.After.(opencdc.StructuredData)
	is.Equal(before["v"], 10.0)
	is.Equal(after["v"], 10.5)

	serde, err := avro.SerdeForType(map[string]any(before))
	is.NoErr(err)

	_, err = serde.Marshal(map[string]any(after))
	is.NoErr(err) // the update encodes with the schema of the first record
}

// TestSource_NumbersAsString: with numbers.asString every number arrives as
// DynamoDB's exact decimal text, including one a float64 does not hold, which
// the default refuses.
func TestSource_NumbersAsString(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(cfg[ConfigTable]), Item: map[string]types.AttributeValue{
		PartitionKey: &types.AttributeValueMemberS{Value: "pkey1"},
		SortKey:      &types.AttributeValueMemberN{Value: "1"},
		"big":        &types.AttributeValueMemberN{Value: "9007199254740993"},
	}})
	is.NoErr(err)

	_, err = openSource(ctx, t, cfg).Read(ctx)
	is.True(errors.Is(err, iterator.ErrNumberNotRepresentable)) // 2^53+1 is refused by default

	cfg["numbers.asString"] = "true"

	rec, err := openSource(ctx, t, cfg).Read(ctx)
	is.NoErr(err)

	got := rec.Payload.After.(opencdc.StructuredData)
	is.Equal(got["big"], "9007199254740993")
	is.Equal(got[SortKey], "1")
}

// TestSource_SetsRefusedByDefault: a record has no set type, so an item with
// a set stops the source with dynamodb.source.set_unsupported, on the
// snapshot and on the stream, instead of becoming a list that a DynamoDB
// destination writes back as L. With sets.asList the set arrives as a list.
func TestSource_SetsRefusedByDefault(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)

	put := func(pkey string, set types.AttributeValue) {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(cfg[ConfigTable]), Item: map[string]types.AttributeValue{
			PartitionKey: &types.AttributeValueMemberS{Value: pkey},
			SortKey:      &types.AttributeValueMemberN{Value: "1"},
			"tags":       set,
		}})
		is.NoErr(err)
	}

	put("snap", &types.AttributeValueMemberSS{Value: []string{"a", "b"}})

	_, err := openSource(ctx, t, cfg).Read(ctx)
	is.True(errors.Is(err, iterator.ErrSetUnsupported)) // snapshot
	is.True(strings.Contains(err.Error(), "tags"))

	// The stream: a source that starts after the snapshot item is deleted.
	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(cfg[ConfigTable]), Key: map[string]types.AttributeValue{
		PartitionKey: &types.AttributeValueMemberS{Value: "snap"},
		SortKey:      &types.AttributeValueMemberN{Value: "1"},
	}})
	is.NoErr(err)

	cdcCfg := map[string]string{}
	for k, v := range cfg {
		cdcCfg[k] = v
	}
	cdcCfg["skipSnapshot"] = "true"

	stream := openSource(ctx, t, cdcCfg)
	time.Sleep(time.Second)
	put("cdc", &types.AttributeValueMemberBS{Value: [][]byte{{1, 2}}})

	readCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	for {
		_, err = stream.Read(readCtx)
		if errors.Is(err, iterator.ErrSetUnsupported) || readCtx.Err() != nil {
			break
		}
	}
	is.True(errors.Is(err, iterator.ErrSetUnsupported)) // stream

	listCfg := map[string]string{}
	for k, v := range cfg {
		listCfg[k] = v
	}
	listCfg["sets.asList"] = "true"

	rec, err := openSource(ctx, t, listCfg).Read(ctx)
	is.NoErr(err)
	is.Equal(rec.Payload.After.(opencdc.StructuredData)["tags"], []any{[]byte{1, 2}})
}

// readThroughMiddleware reads the next record from src, retrying on
// backoff, and decodes its payload with the schema the SDK attached.
func readThroughMiddleware(ctx context.Context, t *testing.T, src sdk.Source) (opencdc.StructuredData, opencdc.StructuredData) {
	t.Helper()

	rctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	for {
		rec, err := src.Read(rctx)
		if errors.Is(err, sdk.ErrBackoffRetry) && rctx.Err() == nil {
			continue
		}

		if err != nil {
			t.Fatalf("read: %v", err)
		}

		subject, err := rec.Metadata.GetPayloadSchemaSubject()
		if err != nil {
			t.Fatal(err)
		}

		version, err := rec.Metadata.GetPayloadSchemaVersion()
		if err != nil {
			t.Fatal(err)
		}

		sch, err := schema.Get(ctx, subject, version)
		if err != nil {
			t.Fatal(err)
		}

		srd, err := sch.Serde()
		if err != nil {
			t.Fatal(err)
		}

		decode := func(d opencdc.Data) opencdc.StructuredData {
			raw, ok := d.(opencdc.RawData)
			if !ok || raw == nil {
				return nil
			}

			var out opencdc.StructuredData
			if err := srd.Unmarshal(raw, &out); err != nil {
				t.Fatal(err)
			}

			return out
		}

		return decode(rec.Payload.Before), decode(rec.Payload.After)
	}
}

// TestSource_UpdateAddsAndRemovesAttribute is the regression test for #435:
// with default settings, an update that adds an attribute stopped the
// pipeline with "avro: missing required field w", on every restart, and an
// update that removes one dropped it from the before image without an error.
// Through the SDK middleware, both updates now arrive with every attribute,
// for the default settings, numbers.asString and sets.asList.
func TestSource_UpdateAddsAndRemovesAttribute(t *testing.T) {
	for _, extra := range []map[string]string{
		{},
		{"numbers.asString": "true"},
		{"sets.asList": "true"},
	} {
		t.Run(fmt.Sprint(extra), func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			client, cfg := prepareSourceIntegrationTest(ctx, t)
			for k, v := range extra {
				cfg[k] = v
			}

			key := map[string]types.AttributeValue{
				PartitionKey: &types.AttributeValueMemberS{Value: "pkey1"},
				SortKey:      &types.AttributeValueMemberN{Value: "1"},
			}
			item := map[string]types.AttributeValue{"v": &types.AttributeValueMemberS{Value: "a"}}
			for k, v := range key {
				item[k] = v
			}
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(cfg[ConfigTable]), Item: item})
			is.NoErr(err)

			src := NewSource() // NewSource already wraps the middleware
			defer func() { _ = src.Teardown(context.Background()) }()
			is.NoErr(sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams))
			is.NoErr(src.Open(ctx, nil))

			_, _ = readThroughMiddleware(ctx, t, src) // snapshot
			time.Sleep(time.Second)

			update := func(expr string, values map[string]types.AttributeValue) {
				_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: aws.String(cfg[ConfigTable]), Key: key,
					UpdateExpression: aws.String(expr), ExpressionAttributeValues: values,
				})
				is.NoErr(err)
			}

			// Add w, and a number n.
			update("SET w = :w, n = :n", map[string]types.AttributeValue{
				":w": &types.AttributeValueMemberS{Value: "b"},
				":n": &types.AttributeValueMemberN{Value: "10"},
			})

			before, after := readThroughMiddleware(ctx, t, src)
			is.Equal(before["w"], nil)
			is.Equal(after["w"], "b")
			if extra["numbers.asString"] == "true" {
				is.Equal(after["n"], "10")
			} else {
				is.Equal(after["n"], 10.0)
			}

			// Remove w: the before image keeps it.
			update("REMOVE w", nil)

			before, after = readThroughMiddleware(ctx, t, src)
			is.Equal(before["w"], "b")
			is.Equal(after["w"], nil)

			if extra["sets.asList"] == "true" {
				// Add a string set.
				update("SET tags = :t", map[string]types.AttributeValue{
					":t": &types.AttributeValueMemberSS{Value: []string{"x"}},
				})

				before, after = readThroughMiddleware(ctx, t, src)
				is.Equal(before["tags"], nil)
				is.Equal(after["tags"], []any{"x"})
			}
		})
	}
}

// TestSource_UpdateListOrMapTypeChange: on LocalStack through the SDK
// middleware, a list changed to NULL and a map changed to NULL arrive with
// both images; a number changed to a list, which one Avro schema cannot hold
// for both images, stops the read with dynamodb.source.payload_schema naming
// the attribute and the workaround, instead of an uncoded encoder error.
func TestSource_UpdateListOrMapTypeChange(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := prepareSourceIntegrationTest(ctx, t)

	key := map[string]types.AttributeValue{
		PartitionKey: &types.AttributeValueMemberS{Value: "pkey1"},
		SortKey:      &types.AttributeValueMemberN{Value: "1"},
	}
	item := map[string]types.AttributeValue{
		"l": &types.AttributeValueMemberL{Value: []types.AttributeValue{&types.AttributeValueMemberS{Value: "s"}}},
		"m": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"k": &types.AttributeValueMemberS{Value: "s"}}},
		"n": &types.AttributeValueMemberN{Value: "1"},
	}
	for k, v := range key {
		item[k] = v
	}
	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(cfg[ConfigTable]), Item: item})
	is.NoErr(err)

	src := NewSource()
	defer func() { _ = src.Teardown(context.Background()) }()
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(src.Open(ctx, nil))

	_, _ = readThroughMiddleware(ctx, t, src) // snapshot
	time.Sleep(time.Second)

	null := &types.AttributeValueMemberNULL{Value: true}
	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(cfg[ConfigTable]), Key: key,
		UpdateExpression:          aws.String("SET l = :null, m = :null"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":null": null},
	})
	is.NoErr(err)

	before, after := readThroughMiddleware(ctx, t, src)
	is.Equal(before["l"], []any{"s"})
	is.Equal(before["m"], map[string]any{"k": "s"})
	is.Equal(after["l"], nil)
	is.Equal(after["m"], nil)

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(cfg[ConfigTable]), Key: key,
		UpdateExpression: aws.String("SET n = :l"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":l": &types.AttributeValueMemberL{Value: []types.AttributeValue{&types.AttributeValueMemberS{Value: "s"}}},
		},
	})
	is.NoErr(err)

	rctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	for {
		_, err = src.Read(rctx)
		if !errors.Is(err, sdk.ErrBackoffRetry) || rctx.Err() != nil {
			break
		}
	}

	is.True(errors.Is(err, ErrPayloadSchema))
	is.True(strings.Contains(err.Error(), `attribute "n"`))
	is.True(strings.Contains(err.Error(), "sdk.schema.extract.payload.enabled: false"))
}

// getItem reads one item by key.
func getItem(ctx context.Context, t *testing.T, client *dynamodb.Client, table string, key map[string]types.AttributeValue) map[string]types.AttributeValue {
	t.Helper()

	out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(table), Key: key, ConsistentRead: aws.Bool(true)})
	if err != nil {
		t.Fatal(err)
	}

	return out.Item
}

// TestDynamoToDynamo_UpdatesMatchSource runs a DynamoDB-to-DynamoDB pipeline
// through both connectors' SDK middleware, with default settings: after an
// insert and each update (an attribute added, removed, changed from number to
// string, set to NULL, and a list set to NULL), the destination item equals
// the source item. Before, a REMOVE stopped the destination with
// "unsupported attribute value type: <nil>", and a NULL did too.
func TestDynamoToDynamo_UpdatesMatchSource(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, srcCfg := prepareSourceIntegrationTest(ctx, t)
	_, dstCfg := prepareDestinationIntegrationTest(ctx, t)

	key := map[string]types.AttributeValue{
		PartitionKey: &types.AttributeValueMemberS{Value: "pkey1"},
		SortKey:      &types.AttributeValueMemberN{Value: "1"},
	}
	item := map[string]types.AttributeValue{
		"v": &types.AttributeValueMemberS{Value: "a"},
		"n": &types.AttributeValueMemberN{Value: "1"},
		"l": &types.AttributeValueMemberL{Value: []types.AttributeValue{&types.AttributeValueMemberS{Value: "s"}}},
	}
	for k, v := range key {
		item[k] = v
	}
	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(srcCfg[ConfigTable]), Item: item})
	is.NoErr(err)

	src := NewSource()
	defer func() { _ = src.Teardown(context.Background()) }()
	is.NoErr(sdk.Util.ParseConfig(ctx, srcCfg, src.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(src.Open(ctx, nil))

	dst := NewDestination()
	defer func() { _ = dst.Teardown(context.Background()) }()
	is.NoErr(sdk.Util.ParseConfig(ctx, dstCfg, dst.Config(), Connector.NewSpecification().DestinationParams))
	is.NoErr(dst.Open(ctx))

	step := func(name string) {
		t.Helper()

		rctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()

		var rec opencdc.Record
		for {
			rec, err = src.Read(rctx)
			if !errors.Is(err, sdk.ErrBackoffRetry) || rctx.Err() != nil {
				break
			}
		}
		is.NoErr(err)

		n, err := dst.Write(ctx, []opencdc.Record{rec})
		if err != nil || n != 1 {
			t.Fatalf("%s: the destination wrote %d records: %v", name, n, err)
		}

		want := getItem(ctx, t, client, srcCfg[ConfigTable], key)
		got := getItem(ctx, t, client, dstCfg[ConfigTable], key)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the destination item is\n%#v\nthe source item is\n%#v", name, got, want)
		}
	}

	step("insert (snapshot)")
	time.Sleep(time.Second)

	update := func(expr string, values map[string]types.AttributeValue) {
		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: aws.String(srcCfg[ConfigTable]), Key: key,
			UpdateExpression: aws.String(expr), ExpressionAttributeValues: values,
		})
		is.NoErr(err)
	}

	update("SET w = :w", map[string]types.AttributeValue{":w": &types.AttributeValueMemberS{Value: "b"}})
	step("add w")

	update("REMOVE w", nil)
	step("remove w")

	update("SET n = :n", map[string]types.AttributeValue{":n": &types.AttributeValueMemberS{Value: "one"}})
	step("n from number to string")

	null := &types.AttributeValueMemberNULL{Value: true}
	update("SET v = :null, l = :null", map[string]types.AttributeValue{":null": null})
	step("v and l to NULL")
}
