# Conduit Connector for <!-- readmegen:name -->Dynamodb<!-- /readmegen:name -->
A DynamoDB connector for [Conduit](https://conduit.io), It provides both, a source and a destination DynamoDB connector.

## How to build?

Run `make build` to build the connector.

## Testing

Run `make test-integration` to run all the integration tests. Tests require Docker to be installed and running.
The command will handle starting and stopping docker containers for you.

If you want to run the integration tests against your AWS DynamoDB instead of docker, You must set the environment
variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`) before running `make test`, 
or before running the tests manually.

<!-- readmegen:description -->
## Source
A source connector that pulls data from a DynamoDB table to downstream resources via Conduit.

The connector starts with a snapshot of the data currently existent in the table, sends these records to the
destination, then starts the CDC (Change Data Capture) mode which will listen to events happening on the table
in real-time, and sends these events' records to the destination (these events include: `updates`, `deletes`, and `inserts`).
You can opt out from taking the snapshot by setting the parameter `skipSnapshot` to `true`, meaning that only the CDC
events will be captured.

The source connector uses [DynamoDB Streams](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html) to get CDC events,
so you need to enable the stream before running the connector. Check out the documentation for [how to enable a DynamoDB Stream](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html#Streams.Enabling).

### Attribute values

Numbers (`N`) arrive as a float64, integers included, so an attribute has one type whatever its values: an update
from `10` to `10.5` keeps the schema extracted from the first record. A number a float64 does not hold exactly stops
the source with `dynamodb.source.number_not_representable`: an integer of 2^53 (9007199254740992) or more in
magnitude, or a decimal with more significant digits than a float64 holds (about 15 to 17). The error names the
attribute path, not the value. Set `numbers.asString: true` to pass every number on as DynamoDB's exact decimal
text instead, for tables with such numbers.

Sets (`NS`, `SS`, `BS`) stop the source with `dynamodb.source.set_unsupported`, naming the attribute path. A record
has no set type, so a set could only arrive as a list, and a DynamoDB destination would write it back as a list
(`L`), not a set, without an error. Set `sets.asList: true` to accept that: sets then arrive as lists (number sets
as lists of numbers, or of strings with `numbers.asString`). An attribute type the connector does not know stops the
source with `dynamodb.source.attribute_type_unsupported`.

### Updates that add or remove attributes

The SDK's schema extraction builds a record's payload schema from its `after` image and encodes `before` with it.
When an update adds or removes an attribute, or changes its type, the two images differ, so the source registers one
payload schema that holds both and attaches it to the record (under the same subject the SDK uses). An attribute
present in only one image is an optional field (default null), and an attribute whose type changes is a union of
both types, so nothing is dropped or converted. An Avro record has no "absent" value: an attribute missing from one
image decodes as `null` there, the same as a DynamoDB `NULL`. So that a DynamoDB destination can tell them apart, the
source lists the attributes absent from the `after` image in the record metadata `dynamodb.after.absent` (a JSON
array of attribute names); the destination leaves those out of the item, so an update that removes an attribute
removes it in the destination too. A list or map changed to or from `NULL` is held too.
One update that changes an attribute between a list or map and another type (for example a number to a list, or a
list to a map) cannot be held by one Avro schema for both images; the source checks that both images round-trip
exactly and otherwise stops with `dynamodb.source.payload_schema`, naming the attribute. The workaround is
`sdk.schema.extract.payload.enabled: false`, which delivers such updates with both images complete and no payload
schema. Up to v0.4.3 an update that added an attribute stopped the pipeline with `avro: missing required field`, on
every restart, and an update that removed one dropped it from the `before` image without an error (#435).

**Breaking change (v0.5.0).** Up to v0.4.3 numbers arrived as strings, an item holding a set (`NS`, `SS`, `BS`)
failed at the plugin boundary, and unknown types arrived as the string `<unknown>`. Numeric partition and sort keys
now arrive as float64 too. Downstream processors or destinations that expect strings need a change: set
`numbers.asString: true` to keep numbers as text (now the exact DynamoDB decimal), or format the field with a
processor. A table holding an integer of 2^53 or more, or a long decimal, stops the source with the code unless
`numbers.asString` is set. Extracted payload and key schemas change from `string` to `double` for number fields, so
a new schema version is registered. A DynamoDB-to-DynamoDB pipeline needs the destination on v0.5.0 too: earlier
destinations write a float with six decimals. Rollback: v0.4.3 resumes from v0.5.0 positions (the key text is
unchanged); downstream gets strings again and items with sets fail again.

## Destination
A destination connector that takes a conduit record and stores it into a DynamoDB table.

The Destination is designed to handle different kinds of operations, based on the `Operation` field in the record
received, the destination will either `insert`, `update` or `delete` the record in the target table. Snapshot records
are always inserted.

> **Note:** Make sure to create the destination table before running the pipeline, the table needs to have the same
schema as the records that will be sent into it, either from the source, or from a processor.

### NULL and removed attributes

A `null` field is written as a DynamoDB `NULL`. A field listed in the record metadata `dynamodb.after.absent` (set by
this connector's source when an update removes an attribute) is left out of the item instead, so the item matches
the source item. Up to v0.4.3 any `null` field stopped the destination with `unsupported attribute value type:
<nil>`. A listed attribute that holds a value is written; the list never deletes a value. A processor that renames,
moves or drops a listed attribute must update the metadata too; otherwise the destination stops with
`dynamodb.destination.absent_metadata_stale`, naming the attribute.

### Numbers

Floats are written with the shortest decimal that reads back as the same float, as AWS's own marshaller writes them,
so no digit is lost. `-0` is stored as `0` (DynamoDB has no negative zero). A float that DynamoDB cannot store, NaN,
an infinity, or a magnitude outside 1E-130 to below 1E+126, is refused with `dynamodb.destination.number_not_representable`;
the error names the field path, not the value. The record is not written or acknowledged, and the pipeline's error
policy decides what happens next. Fix it upstream (for example with a processor that drops or clamps the field).

Versions up to v0.4.3 wrote floats with 6 decimal places: digits after the sixth were cut, magnitudes below about
5e-7 were written as `0`, and an item with a float key could sit under the wrong key. Repair needs a full re-sync,
plus deleting items written under truncated keys.
<!-- /readmegen:description -->

## Source Configuration Parameters

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "dynamodb"
        type: source
        settings:
          # AWS region.
          # Type: string
          # Required: yes
          aws.region: ""
          # Table is the DynamoDB table name to pull data from, or push data
          # into.
          # Type: string
          # Required: yes
          table: ""
          # AWS access key id. Optional - if not provided, the connector will
          # use the default credential chain (environment variables, shared
          # credentials file, or IAM role). For production environments, it's
          # recommended to use the default credential chain with IAM roles
          # rather than static credentials.
          # Type: string
          # Required: no
          aws.accessKeyId: ""
          # AWS AssumeRoleChain. Optional - if not provided, the connector will
          # use the default credential chain.
          # Type: string
          # Required: no
          aws.assumeRoleArn: ""
          # AWS secret access key. Optional - if not provided, the connector
          # will use the default credential chain (environment variables, shared
          # credentials file, or IAM role). For production environments, it's
          # recommended to use the default credential chain with IAM roles
          # rather than static credentials.
          # Type: string
          # Required: no
          aws.secretAccessKey: ""
          # AWS temporary session token. Optional - if not provided, the
          # connector will use the default credential chain. Note that to keep
          # the connector running long-term, you should use the default
          # credential chain rather than temporary session tokens which will
          # expire. For production environments, it's recommended to use IAM
          # roles (IRSA, EC2 instance profile, or ECS task role).
          # Type: string
          # Required: no
          aws.sessionToken: ""
          # The URL for AWS (useful when testing the connector with localstack).
          # Type: string
          # Required: no
          aws.url: ""
          # Discovery polling period for the CDC mode of how often to check for
          # new shards in the DynamoDB Stream, formatted as a time.Duration
          # string.
          # Type: duration
          # Required: no
          discoveryPollingPeriod: "10s"
          # NumbersAsString passes every number (N, and each member of NS) on as
          # its exact decimal text. By default a number becomes a float64, and a
          # number a float64 does not hold exactly stops the source with
          # dynamodb.source.number_not_representable.
          # Type: bool
          # Required: no
          numbers.asString: "false"
          # Records polling period for the CDC mode of how often to get new
          # records from a shard, formatted as a time.Duration string.
          # Type: duration
          # Required: no
          recordsPollingPeriod: "1s"
          # SetsAsList passes sets (NS, SS, BS) on as lists. A record has no set
          # type, so by default a set attribute stops the source with
          # dynamodb.source.set_unsupported rather than becoming a list
          # silently: a DynamoDB destination would write that list back as L,
          # not as a set.
          # Type: bool
          # Required: no
          sets.asList: "false"
          # SkipSnapshot determines weather to skip the snapshot or not.
          # Type: bool
          # Required: no
          skipSnapshot: "false"
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

## Destination Configuration Parameters

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "dynamodb"
        type: destination
        settings:
          # AWS region.
          # Type: string
          # Required: yes
          aws.region: ""
          # Table is the DynamoDB table name to pull data from, or push data
          # into.
          # Type: string
          # Required: yes
          table: ""
          # AWS access key id. Optional - if not provided, the connector will
          # use the default credential chain (environment variables, shared
          # credentials file, or IAM role). For production environments, it's
          # recommended to use the default credential chain with IAM roles
          # rather than static credentials.
          # Type: string
          # Required: no
          aws.accessKeyId: ""
          # AWS AssumeRoleChain. Optional - if not provided, the connector will
          # use the default credential chain.
          # Type: string
          # Required: no
          aws.assumeRoleArn: ""
          # AWS secret access key. Optional - if not provided, the connector
          # will use the default credential chain (environment variables, shared
          # credentials file, or IAM role). For production environments, it's
          # recommended to use the default credential chain with IAM roles
          # rather than static credentials.
          # Type: string
          # Required: no
          aws.secretAccessKey: ""
          # AWS temporary session token. Optional - if not provided, the
          # connector will use the default credential chain. Note that to keep
          # the connector running long-term, you should use the default
          # credential chain rather than temporary session tokens which will
          # expire. For production environments, it's recommended to use IAM
          # roles (IRSA, EC2 instance profile, or ECS task role).
          # Type: string
          # Required: no
          aws.sessionToken: ""
          # The URL for AWS (useful when testing the connector with localstack).
          # Type: string
          # Required: no
          aws.url: ""
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->

![scarf pixel connector-dynamodb-readme](https://static.scarf.sh/a.png?x-pxid=cbb3901b-e502-4106-aa10-0b0726532dd6)