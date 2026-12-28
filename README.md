[![Build Status][badge-travis]][travis]
[![Test Coverage][badge-coverage]][coverage]
[![david Dependencies][badge-david-deps]][david-deps]
[![david Dev Dependencies][badge-david-dev-deps]][david-dev-deps]
[![license][badge-license]][license]

# no-kafka

__no-kafka__ is [Apache Kafka](https://kafka.apache.org) client for Node.js with [new unified consumer API](#groupconsumer-new-unified-consumer-api) support.

Supports Kafka 0.9+ through 4.1+ protocol (automatic version negotiation via ApiVersions). Includes KIP-482 flexible version encoding, KIP-516 topic IDs (UUIDs), KIP-890 Transaction V2 (implicit partition/offset registration, epoch bumping), KIP-951 leader discovery optimizations, KIP-699 batch coordinator lookup, KIP-709 multi-group offset fetch, KIP-588 producer epoch recovery, KIP-899 client re-bootstrap, KIP-390 compression levels, sync and async Gzip, Snappy, LZ4, and Zstd compression, producer batching and controllable retries, rack-aware fetching, static group membership, cooperative/incremental rebalancing (KIP-429), and offers few predefined group assignment strategies and producer partitioner option.

All methods will return a [Promise](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Promise)

__Please check a [CHANGELOG](CHANGELOG.md) for backward incompatible changes in version 3.x__

* [Using](#using)
* [Producer](#producer)
  * [Keyed Messages](#keyed-messages)
  * [Batching (grouping) produce requests](#batching-grouping-produce-requests)
  * [Custom Partitioner](#custom-partitioner)
  * [Idempotent Producer](#idempotent-producer)
  * [Transactional Producer](#transactional-producer)
  * [Producer options](#producer-options)
* [Simple Consumer](#simpleconsumer)
  * [Simple Consumer options](#simpleconsumer-options)
* [Group Consumer](#groupconsumer-new-unified-consumer-api)
  * [Assignment strategies](#assignment-strategies)
  * [Cooperative Rebalancing](#cooperative-rebalancing)
  * [Group Consumer options](#groupconsumer-options)
* [Group Admin](#groupadmin-consumer-groups-api)
* [Compression](#compression)
* [Connection](#connection)
  * [SSL](#ssl)
  * [Remapping Broker Addresses](#remapping-broker-addresses)
* [Logging](#logging)
* [Topic Creation](#topic-creation)
* [License](#license-mit)

## Using

* [download and install Kafka](https://kafka.apache.org/documentation.html#quickstart)
* create your test topic:

```shell
kafka-topics.sh --zookeeper 127.0.0.1:2181 --create --topic kafka-test-topic --partitions 3 --replication-factor 1
```

* install __no-kafka__

```shell
npm install no-kafka
```


## Producer

Example:

```javascript
var Kafka = require('no-kafka');
var producer = new Kafka.Producer();

return producer.init().then(function(){
  return producer.send({
      topic: 'kafka-test-topic',
      partition: 0,
      message: {
          value: 'Hello!'
      }
  });
})
.then(function (result) {
  /*
  [ { topic: 'kafka-test-topic', partition: 0, offset: 353 } ]
  */
});
```

Send and retry if failed within 100ms delay:

```javascript
return producer.send(messages, {
  retries: {
    attempts: 2,
    delay: {
      min: 100,
      max: 300
    }
  }
});
```

### Batching (grouping) produce requests

These calls share a batch until one partition reaches 1024 bytes of values or 100 ms elapse. Strings count as UTF-8 bytes.

```javascript
producer.send(messages, {
  batch: {
    size: 1024,
    maxWait: 100
  }
});
producer.send(messages, {
  batch: {
    size: 1024,
    maxWait: 100
  }
});
```

Please note, that if you pass different options to the `send()` method then these messages will be grouped into separate batches:

```javascript
// will be sent in batch 1
producer.send(messages, {
  batch: {
    size: 1024,
    maxWait: 100
  },
  codec: Kafka.COMPRESSION_GZIP
});
// will be sent in batch 2
producer.send(messages, {
  batch: {
    size: 1024,
    maxWait: 100
  },
  codec: Kafka.COMPRESSION_SNAPPY
});
```

### Keyed Messages

Send a message with the key:

```javascript
producer.send({
    topic: 'kafka-test-topic',
    partition: 0,
    message: {
        key: 'some-key'
        value: 'Hello!'
    }
});
```

The default partitioner hashes the key as the bytes sent: a Buffer as is, anything else as `String(key)` in UTF-8, as the Java client does for string keys. So `key: 5` and `key: '5'` go to the same partition. Before this, a number key was hashed as that many zero bytes, and negative, boolean and object keys threw. To keep the old partitions for non-negative integer keys, override `hashKey`:

```javascript
MyPartitioner.prototype.hashKey = function (key) {
    return Kafka.DefaultPartitioner.prototype.hashKey.call(this, typeof key === 'number' ? Buffer.alloc(key) : key);
};
```

### Custom Partitioner

Example: override the default partitioner with a custom partitioner that only uses a portion of the key.

```javascript
var util  = require('util');
var Kafka = require('no-kafka');

var Producer           = Kafka.Producer;
var DefaultPartitioner = Kafka.DefaultPartitioner;

function MyPartitioner() {
    DefaultPartitioner.apply(this, arguments);
}

util.inherits(MyPartitioner, DefaultPartitioner);

MyPartitioner.prototype.getKey = function getKey(message) {
    return message.key.split('-')[0];
};

var producer = new Producer({
    partitioner : new MyPartitioner()
});

return producer.init().then(function(){
  return producer.send({
      topic: 'kafka-test-topic',
      message: {
          key   : 'namespace-key',
          value : 'Hello!'
      }
  });
});
```

### Idempotent Producer

Ensures exactly-once delivery semantics per partition. Requires Kafka 0.11+.

```javascript
var producer = new Kafka.Producer({
    idempotent: true
});

return producer.init().then(function () {
    // Producer automatically obtains a producer ID from the broker.
    // requiredAcks is forced to -1 (all replicas).
    // Sequence numbers are tracked per topic:partition.
    return producer.send({
        topic: 'kafka-test-topic',
        partition: 0,
        message: { value: 'exactly-once message' }
    });
});
```

Notes on idempotent mode:
* Idempotent (and transactional) sends are serialized — at most one produce request is in flight at a time — so stamped sequence numbers reach the broker in order. This trades some throughput for correctness, matching the Java client's safe behavior.
* Each occurrence of a message gets its own sequence number, even if you reuse the same object. Retries keep the original sequence number so the broker can deduplicate. The producer references the message payload until `send()` settles, so leave its contents unchanged until then.
* If an attempt fails with an unknown outcome, the producer automatically re-initializes its producer id before the next send to obtain a fresh sequence space.

### Transactional Producer

Enables atomic writes across multiple partitions. Requires Kafka 0.11+ with transactions enabled.

```javascript
var producer = new Kafka.Producer({
    transactionalId: 'my-transactional-id'
    // idempotent is automatically forced to true
});

return producer.init().then(function () {
    producer.beginTransaction();

    return producer.send({
        topic: 'topic-a',
        partition: 0,
        message: { value: 'msg-1' }
    })
    .then(function () {
        return producer.send({
            topic: 'topic-b',
            partition: 0,
            message: { value: 'msg-2' }
        });
    })
    .then(function () {
        // commit atomically (or use abortTransaction() to discard)
        return producer.commitTransaction();
    });
});
```

Transaction methods:
* `beginTransaction()` - start a new transaction (synchronous). A transactional producer's `send()` rejects outside a transaction.
* `commitTransaction()` - commit the current transaction (returns Promise). Batches still waiting on their `batch.maxWait` timer are flushed first so they are included in the transaction, and pending `sendOffsets()` calls are waited for. Rejects without committing if any send or `sendOffsets()` call in the transaction failed; call `abortTransaction()` then. If it rejects after sending the commit (for example the connection dropped), the transaction may have committed: retry `commitTransaction()`. `abortTransaction()` then rejects if the commit went through.
* `abortTransaction()` - abort the current transaction (returns Promise). Also flushes queued batches and waits for pending `sendOffsets()` calls first.
* `sendOffsets(offsets, groupId)` - commit consumer offsets for `groupId` as part of the transaction (returns Promise). `offsets` is an array of `{topic, partition, offset, metadata}` where `offset` is the next offset to consume (the last processed + 1), as Kafka stores it; `GroupConsumer.commitOffset()` instead takes the last processed offset and adds 1. Rejects while `commitTransaction()` or `abortTransaction()` is running, as do `send()` and a second commit or abort.

Other producer methods:
* `flush()` - send out all batches currently waiting on their `batch.maxWait` timer and wait for them to settle (returns Promise)

### Producer options:
* `idempotent` - enable idempotent producer for exactly-once delivery, defaults to `false`. Forces `requiredAcks` to -1. Requires Kafka 0.11+
* `transactionalId` - unique identifier for transactional producer. Setting this implies `idempotent: true`. Requires Kafka 0.11+ with transactions enabled
* `requiredAcks` - require acknoledgments for produce request. If it is 0 the server will not send any response.  If it is 1 (default), the server will wait the data is written to the local log before sending a response. If it is -1 the server will block until the message is committed by all in sync replicas before sending a response. For any number > 1 the server will block waiting for this number of acknowledgements to occur (but the server will never wait for more acknowledgements than there are in-sync replicas).
* `timeout` - timeout in ms for produce request
* `clientId` - ID of this client, defaults to 'no-kafka-client'
* `connectionString` - comma delimited list of initial brokers list, defaults to '127.0.0.1:9092'
* `reconnectionDelay` - controls optionally progressive delay between reconnection attempts in case of network error:
  * `min` - minimum delay, used as increment value for next attempts, defaults to 1000ms
  * `max` - maximum delay value, defaults to 1000ms
* `partitioner` - Class instance used to determine topic partition for message. If message already specifies a partition, the partitioner won't be used. The partitioner must inherit from [`Kafka.DefaultPartitioner`](lib/assignment/partitioners/default.js). The `partition` method receives 3 arguments: the topic name, an array with topic partitions, and the message (useful to partition by key, etc.). `partition` can be sync or async (return a Promise).
* `retries` - controls number of attempts at delay between them when produce request fails
  * `attempts` - number of total attempts to send the message, defaults to 3
  * `delay` - controls delay between retries, the delay is progressive and incrememented with each attempt with `min` value steps up to but not exceeding `max` value
    * `min` - minimum delay, used as increment value for next attempts, defaults to 1000ms
    * `max` - maximum delay value, defaults to 3000ms
* `codec` - compression codec, one of Kafka.COMPRESSION_NONE, Kafka.COMPRESSION_SNAPPY, Kafka.COMPRESSION_GZIP, Kafka.COMPRESSION_LZ4, Kafka.COMPRESSION_ZSTD
* `compressionLevel` - compression level, defaults to -1 (codec default). Gzip: 0-9, Zstd: 1-22, LZ4: >= 0 enables high compression, Snappy: ignored
* `rebootstrap` - boolean, re-resolve bootstrap servers when all known brokers are unavailable (KIP-899), defaults to `false`
* `batch` - control batching (grouping) of requests
  * `size` - group messages together until the values queued for one partition reach this many bytes (as Java's `batch.size`, per partition; a topic's messages without a partition count against each of its partitions, since any may take them), then send everything queued, defaults to 16384 bytes. As in Java, a send that would take a partition's batch past this goes in the next request, as does one that would take a request past 1 MiB of values (Java's `max.request.size` default); a single larger send goes on its own. Set to 0 to disable batching.
  * `maxWait` - send grouped messages after this amount of milliseconds expire even if no partition's queued messages have reached `batch.size` yet, defaults to 10ms. Set to 0 to disable batching.
* `asyncCompression` - boolean, use asynchronouse compression instead of synchronous, defaults to `true`
* `connectionTimeout` - timeout for establishing connection to Kafka in milliseconds, defaults to 3000ms
* `socketTimeout` - timeout for Kafka connection socket in milliseconds, defaults to 0 (disabled)

## SimpleConsumer

Manually specify topic, partition and offset when subscribing. Suitable for simple use cases.

Example:

```javascript
var consumer = new Kafka.SimpleConsumer();

// data handler function can return a Promise
var dataHandler = function (messageSet, topic, partition) {
    messageSet.forEach(function (m) {
        console.log(topic, partition, m.offset, m.message.value.toString('utf8'));
        // with Kafka 0.11+, messages also include:
        // m.message.timestamp - message timestamp (milliseconds)
        // m.message.headers   - array of {key, value} headers
    });
};
```

If the handler throws or returns a rejected Promise, the consume offset is NOT
advanced and the same batch is redelivered on the next fetch cycle
(at-least-once delivery). Make handlers idempotent, and resolve (after logging /
dead-lettering) for messages you want to skip.

```javascript

return consumer.init().then(function () {
    // Subscribe partitons 0 and 1 in a topic:
    return consumer.subscribe('kafka-test-topic', [0, 1], dataHandler);
});
```

Subscribe (or change subscription) to specific offset and limit maximum received MessageSet size:

```javascript
consumer.subscribe('kafka-test-topic', 0, {offset: 20, maxBytes: 30}, dataHandler)
```

Subscribe to latest or earliest offsets in the topic/parition:

```javascript
consumer.subscribe('kafka-test-topic', 0, {time: Kafka.LATEST_OFFSET}, dataHandler)
consumer.subscribe('kafka-test-topic', 0, {time: Kafka.EARLIEST_OFFSET}, dataHandler)
```

Subscribe to all partitions in a topic:

```javascript
consumer.subscribe('kafka-test-topic', dataHandler)
```

Commit offset(s) (V0, Kafka saves these commits to Zookeeper)

```javascript
consumer.commitOffset([
  {
      topic: 'kafka-test-topic',
      partition: 0,
      offset: 1
  },
  {
      topic: 'kafka-test-topic',
      partition: 1,
      offset: 2
  }
])
```

Fetch commited offset(s)

```javascript
consumer.fetchOffset([
  {
      topic: 'kafka-test-topic',
      partition: 0
  },
  {
      topic: 'kafka-test-topic',
      partition: 1
  }
]).then(function (result) {
/*
[ { topic: 'kafka-test-topic',
    partition: 1,
    offset: 2,
    metadata: null,
    error: null },
  { topic: 'kafka-test-topic',
    partition: 0,
    offset: 1,
    metadata: null,
    error: null } ]
*/
});
```

### SimpleConsumer options
* `isolationLevel` - controls visibility of transactional messages. `0` (default) for `read_uncommitted`, `1` for `read_committed`. Requires Kafka 0.11+
* `groupId` - group ID for comitting and fetching offsets. Defaults to 'no-kafka-group-v0'
* `maxWaitTime` - maximum amount of time in milliseconds to block waiting if insufficient data is available at the time the fetch request is issued, defaults to 100ms
* `idleTimeout` - delay before the next fetch after a round that delivered nothing, failed in a handler or hit an error, defaults to 1000ms. After a round whose handlers moved an offset forward, the next fetch starts at once (the broker waits up to `maxWaitTime` when there is nothing new)
* `minBytes` - minimum number of bytes to wait from Kafka before returning the fetch call, defaults to 1 byte
* `maxBytes` - maximum size of messages in a fetch response, defaults to 1MB
* `clientId` - ID of this client, defaults to 'no-kafka-client'
* `connectionString` - comma delimited list of initial brokers list, defaults to '127.0.0.1:9092'
* `reconnectionDelay` - controls optionally progressive delay between reconnection attempts in case of network error:
  * `min` - minimum delay, used as increment value for next attempts, defaults to 1000ms
  * `max` - maximum delay value, defaults to 1000ms
* `recoveryOffset` - recovery position (time) which will used to recover subscription in case of OffsetOutOfRange error, defaults to Kafka.LATEST_OFFSET
* `asyncCompression` - boolean, use asynchronouse decompression instead of synchronous, defaults to `true`
* `rackId` - rack identifier for this consumer, enables rack-aware fetching from the closest replica (KIP-392). Requires Kafka 2.4+
* `handlerConcurrency` - specify concurrency level for the consumer handler function, defaults to 10
* `connectionTimeout` - timeout for establishing connection to Kafka in milliseconds, defaults to 3000ms
* `socketTimeout` - timeout for Kafka connection socket in milliseconds, defaults to 0 (disabled)

## GroupConsumer (new unified consumer API)

Specify an assignment strategy (or use __no-kafka__ built-in consistent or round robin assignment strategy) and subscribe by specifying only topics. Elected group leader will automatically assign partitions between all group members.

Example:

```javascript
var consumer = new Kafka.GroupConsumer();

var dataHandler = function (messageSet, topic, partition) {
    return messageSet.reduce(function (p, m) {
        return p.then(function () {
            console.log(topic, partition, m.offset, m.message.value.toString('utf8'));
            // commit offset
            return consumer.commitOffset({topic: topic, partition: partition, offset: m.offset, metadata: 'optional'});
        });
    }, Promise.resolve());
};

var strategies = [{
    subscriptions: ['kafka-test-topic'],
    handler: dataHandler
}];

consumer.init(strategies); // all done, now wait for messages in dataHandler
```

### Assignment strategies

__no-kafka__ provides three built-in strategies:
* `Kafka.WeightedRoundRobinAssignmentStrategy` weighted round robin assignment (based on [wrr-pool](https://github.com/oleksiyk/wrr-pool)).
* `Kafka.ConsistentAssignmentStrategy` which is based on a consistent [hash ring](https://github.com/3rd-Eden/node-hashring) and so provides consistent assignment across consumers in a group based on supplied `metadata.id` and `metadata.weight` options.
* `Kafka.DefaultAssignmentStrategy` simple round robin assignment strategy (default).

Using `Kafka.WeightedRoundRobinAssignmentStrategy`:

```javascript
var strategies = {
    subscriptions: ['kafka-test-topic'],
    metadata: {
        weight: 4
    },
    strategy: new Kafka.WeightedRoundRobinAssignmentStrategy(),
    handler: dataHandler
};
// consumer.init(strategies)....
```

Using `Kafka.ConsistentAssignmentStrategy`:

```javascript
var strategies = {
    subscriptions: ['kafka-test-topic'],
    metadata: {
        id: process.argv[2] || 'consumer_1',
        weight: 50
    },
    strategy: new Kafka.ConsistentAssignmentStrategy(),
    handler: dataHandler
};
// consumer.init(strategies)....
```
Note that each consumer in a group should have its own and consistent metadata.id.

You can also write your own assignment strategy by inheriting from Kafka.DefaultAssignmentStrategy and overwriting `assignment` method.

### Cooperative Rebalancing

By default, when a consumer group rebalances (member joins or leaves), all consumers stop consuming all partitions, rejoin, and get new assignments (eager/stop-the-world mode). With cooperative rebalancing (KIP-429), consumers only revoke partitions that are moving to a different owner, keeping unaffected partitions active throughout the rebalance.

Enable cooperative mode by setting `cooperative: true` in the strategy options:

```javascript
var consumer = new Kafka.GroupConsumer();

consumer.init({
    subscriptions: ['kafka-test-topic'],
    handler: dataHandler,
    cooperative: true,
    onPartitionsRevoked: function (partitions, remainingMs) {
        // optional: called when partitions are revoked from this consumer
        // partitions is an array of {topic, partition}
        // remainingMs is how long the rebalance will wait for a returned promise (0 = not awaited)
        console.log('Revoked:', partitions);
    },
    onPartitionsAssigned: function (partitions) {
        // optional: called when new partitions are assigned to this consumer
        // partitions is an array of {topic, partition}
        console.log('Assigned:', partitions);
    }
});
```

During a cooperative rebalance the leader first tells current owners which partitions to release, then assigns those partitions to their new owners. Consumers keep fetching their other partitions. If a consumer loses membership and rejoins from scratch, it revokes all previous subscriptions before requesting a new assignment.

This is a client-side-only feature and works with any Kafka broker version supported by no-kafka.

### GroupConsumer options

* `isolationLevel` - controls visibility of transactional messages. `0` (default) for `read_uncommitted`, `1` for `read_committed`. Requires Kafka 0.11+
* `groupId` - group ID for comitting and fetching offsets. Defaults to 'no-kafka-group-v0.9'
* `maxWaitTime` - maximum amount of time in milliseconds to block waiting if insufficient data is available at the time the fetch request is issued, defaults to 100ms
* `idleTimeout` - delay before the next fetch after a round that delivered nothing, failed in a handler or hit an error, defaults to 1000ms. After a round whose handlers moved an offset forward, the next fetch starts at once (the broker waits up to `maxWaitTime` when there is nothing new)
* `minBytes` - minimum number of bytes to wait from Kafka before returning the fetch call, defaults to 1 byte
* `maxBytes` - maximum size of messages in a fetch response
* `clientId` - ID of this client, defaults to 'no-kafka-client'
* `connectionString` - comma delimited list of initial brokers list, defaults to '127.0.0.1:9092'
* `reconnectionDelay` - controls optionally progressive delay between reconnection attempts in case of network error:
  * `min` - minimum delay, used as increment value for next attempts, defaults to 1000ms
  * `max` - maximum delay value, defaults to 1000ms
* `sessionTimeout` - session timeout in ms, min 6000, max 30000, defaults to `15000`
* `heartbeatTimeout` - delay between heartbeat requests in ms, defaults to `1000`
* `revokeTimeout` - budget in ms for waiting on the `onPartitionsRevoked` callback across one rebalance, defaults to half of `sessionTimeout`. It is shared, not per-drain: a cooperative rebalance can revoke in two phases within a single heartbeat-suspended rejoin, so the first drain gets the full window and a later one gets whatever remains; once the budget is spent the callback is still invoked but not awaited, with a warning. `0` means notify but do not wait (the callback still runs, nothing is awaited). Invalid values fall back to the default with a warning. Heartbeats are suspended for the duration of the wait and the drain is only one step of a rebalance, so a value above half of `sessionTimeout` leaves little budget for JoinGroup/SyncGroup/fetchOffset and risks eviction; that case is warned about at construction
* `retentionTime` - offset retention time in ms, defaults to 1 day (24 * 3600 * 1000)
* `startingOffset` - starting position (time) when there is no commited offset, defaults to `Kafka.LATEST_OFFSET`
* `recoveryOffset` - recovery position (time) which will used to recover subscription in case of OffsetOutOfRange error, defaults to Kafka.LATEST_OFFSET
* `rackId` - rack identifier for this consumer, enables rack-aware fetching from the closest replica (KIP-392). Requires Kafka 2.4+
* `groupInstanceId` - unique instance identifier for static group membership (KIP-345). When set, the consumer skips LeaveGroup on shutdown so it can rejoin the group without triggering a rebalance (without it, `end()` leaves the group; if a join is still waiting for its member ID, it waits for it, up to `sessionTimeout`, to leave with it). If another consumer registers with the same `groupInstanceId`, the broker returns `FencedInstanceId` and the original consumer shuts down. Requires Kafka 2.4+
* `asyncCompression` - boolean, use asynchronouse decompression instead of synchronous, defaults to `true`
* `handlerConcurrency` - specify concurrency level for the consumer handler function, defaults to 10
* `connectionTimeout` - timeout for establishing connection to Kafka in milliseconds, defaults to 3000ms
* `socketTimeout` - timeout for Kafka connection socket in milliseconds, defaults to 0 (disabled)

Strategy-level options (passed in the strategy object to `init()`):
* `cooperative` - boolean, enable cooperative/incremental rebalancing (KIP-429). Defaults to `false` (eager mode)
* `onPartitionsRevoked` - function, optional callback invoked with an array of `{topic, partition}` when partitions are revoked: on a cooperative rebalance, on an eager rebalance, and on a full rejoin. The full-rejoin case only fires in cooperative mode, where `ownedPartitions` is tracked; in eager mode a full rejoin drains through its re-subscribe instead, which still happens before any partition is re-fetched. If it returns a promise, the rebalance waits for it before re-subscribing, so the callback can commit any in-flight work and avoid re-delivery of an already emitted batch. The wait is bounded by `revokeTimeout`; if the callback rejects or times out, a warning is logged and the rebalance continues. The callback receives the time the rebalance will actually wait as its second argument: the budget is shared across the rebalance and JoinGroup/SyncGroup spend it before the drain runs, so this can be well under `revokeTimeout` (`0` means not awaited). A callback that bounds its own drain must stay under it, or the rebalance moves on while the callback's in-flight work can still commit for a partition it no longer owns. **The drain reduces re-delivery, it does not eliminate it** — a rejected or timed-out drain, no registered callback, or `revokeTimeout: 0` all fall back to re-subscribing from the last committed offset, and a handler that is still running when the drain completes is not waited for. Message handlers must remain idempotent
* `onPartitionsAssigned` - function, optional callback invoked with an array of `{topic, partition}` when new partitions are assigned during a cooperative rebalance. It is not awaited; a throw or rejection from it is logged and the rebalance carries on.

## GroupAdmin (consumer groups API)

Offers methods:

* `listGroups` - list existing consumer groups
* `describeGroup` - describe existing group by its id
* `fetchConsumerLag` - fetches consumer lag for topics/partitions

listGroups, describeGroup:

```javascript
var admin = new Kafka.GroupAdmin();

return admin.init().then(function(){
    return admin.listGroups().then(function(groups){
        // [ { groupId: 'no-kafka-admin-test-group', protocolType: 'consumer' } ]
        return admin.describeGroup('no-kafka-admin-test-group').then(function(group){
            /*
            { error: null,
              groupId: 'no-kafka-admin-test-group',
              state: 'Stable',
              protocolType: 'consumer',
              protocol: 'DefaultAssignmentStrategy',
              members:
               [ { memberId: 'group-consumer-82646843-b4b8-4e91-94c9-b4708c8b05e8',
                   clientId: 'group-consumer',
                   clientHost: '/192.168.1.4',
                   version: 0,
                   subscriptions: [ 'kafka-test-topic'],
                   metadata: <Buffer 63 6f 6e 73 75 6d 65 72 2d 6d 65 74 61 64 61 74 61>,
                   memberAssignment:
                    { _blength: 44,
                      version: 0,
                      partitionAssignment:
                       [ { topic: 'kafka-test-topic',
                           partitions: [ 0, 1, 2 ] },
                          ],
                      metadata: null } },
                  ] }
             */
        })
    });
});
```

fetchConsumerLag:
```javascript
var admin = new Kafka.GroupAdmin();

return admin.init().then(function(){
    return admin.fetchConsumerLag('no-kafka-admin-test-group', [{
        topicName: 'kafka-test-topic',
        partitions: [0, 1, 2]
    }]).then(function (consumerLag) {
        /*
        [ { topic: 'kafka-test-topic',
            partition: 0,
            offset: 11300,
            highwaterMark: 11318,
            consumerLag: 18 },
          { topic: 'kafka-test-topic',
            partition: 1,
            offset: 10380,
            highwaterMark: 10380,
            consumerLag: 0 },
          { topic: 'kafka-test-topic',
            partition: 2,
            offset: -1,
            highwaterMark: 10435,
            consumerLag: null } ]
         */
    });
});
```

Note that group consumer has to commit offsets first, in order for consumerLag to be available. Otherwise the offset will be set to -1.

## Compression

__no-kafka__ supports Snappy, Gzip, LZ4, and Zstd compression. To use Snappy you must install the `snappy` NPM module (`npm install snappy`). To use LZ4 you must install the `lz4` NPM module (`npm install lz4`). To use Zstd you must install the `zstd-napi` NPM module (`npm install zstd-napi`).

Decompressed batch output is capped at 128MB by default to protect consumers against decompression bombs. The limit can be tuned via `require('no-kafka/lib/protocol/misc/compression').maxOutputSize`. Every codec stops once its output passes the cap (lz4 within one block of it, 4MB at most), so a small batch that inflates to gigabytes is rejected without allocating them. LZ4 batches must be standard LZ4 frames, as Kafka writes them; skippable frames are rejected. The cap applies to each batch. A Simple or Group consumer also decodes a partition's batches one at a time and stops once they have inflated to the cap together; the remaining batches are fetched again next round. A partition's fetch therefore decompresses at most about twice the cap, and memory per fetch is a multiple of it only across partitions. A ShareConsumer decodes each batch on its own, up to the cap for each.

A Simple or Group consumer never skips a batch it cannot decompress or decode (over the cap, a codec module that isn't installed, corrupt data): it delivers the records before it and then stops at that offset, retrying every `idleTimeout` and logging a warning (and, every 5th failure in a row at the same offset, an error naming the partition and offset, for alerting), so no record is lost. To get past it, raise `maxOutputSize` or install the missing codec. A ShareConsumer skips such a batch instead and leaves its offsets out of `acquiredRecords`; the broker redelivers those records and archives them once they reach the delivery limit.

`ShareConsumer.acknowledge()` takes a delivery's records only while its handler runs: acknowledge them before the promise the handler returns settles, the equivalent of the Java client's rule that records are acknowledged before the next `poll()`. A later acknowledgement is logged and not sent, and those records are redelivered; this keeps it from being applied to records delivered again since, or to a topic recreated under the same name. An acknowledgement carries only topic, partition and offset, so one made after its handler settled (from a timer, say) cannot be told apart if it happens to arrive while a later delivery of the same partition and offset is being handled: it is then taken for those records. Don't acknowledge after the handler's promise settles. Acquired offsets that hold no record (compacted away, or control records) are acknowledged as gaps automatically; a partition delivered with nothing but gaps doesn't call the handler. Acknowledgements for a partition a rebalance revoked are still sent, on the next fetch to the broker that delivered its records, while that broker's share session is open. `end()` sends the acknowledgements made so far, closes every open share session (releasing records still being handled) and leaves within 30 seconds; it doesn't wait for handlers still running, and nothing is fetched or delivered after it. After a round whose handlers all resolved, the next fetch starts at once, as the Java client's next `poll()` does. A round in which records were released waits `idleTimeout` before the next fetch, so they don't come straight back and use up the broker's delivery limit in milliseconds: that is a round whose handler released records itself with `ACKNOWLEDGE_TYPE.RELEASE`, or one whose handler rejected (its unacknowledged records are released for it).

Enable compression in Producer:

```javascript
var Kafka = require('no-kafka');

var producer = new Kafka.Producer({
    clientId: 'producer',
    codec: Kafka.COMPRESSION_SNAPPY // Kafka.COMPRESSION_NONE, Kafka.COMPRESSION_SNAPPY, Kafka.COMPRESSION_GZIP, Kafka.COMPRESSION_LZ4, Kafka.COMPRESSION_ZSTD
});
```

You can also specify a compression level to control the compression ratio vs. speed tradeoff:

```javascript
var producer = new Kafka.Producer({
    clientId: 'producer',
    codec: Kafka.COMPRESSION_GZIP,
    compressionLevel: 9 // max compression (Gzip: 0-9, Zstd: 1-22, LZ4: >= 0 for HC mode)
});
```

Alternatively just send some messages with specified compression codec (overwrites codec set in contructor):

```javascript
return producer.send({
    topic: 'kafka-test-topic',
    partition: 0,
    message: { value: 'p00' }
}, { codec: Kafka.COMPRESSION_SNAPPY })
```

By default __no-kafka__ will use asynchronous compression and decompression.
Disable async compression/decompression (and use sync) with `asyncCompression` option (synchronous Gzip is not availble in node < 0.11):

Producer:

```javascript
var producer = new Kafka.Producer({
    clientId: 'producer',
    asyncCompression: false, // use sync compression/decompression
    codec: Kafka.COMPRESSION_SNAPPY
});
```

Consumer:

```javascript
var consumer = new Kafka.SimpleConsumer({
    idleTimeout: 100,
    clientId: 'simple-consumer',
    asyncCompression: true
});
```

## Connection

### Initial Brokers

__no-kafka__ will connect to the hosts specified in `connectionString` constructor option unless it is omitted. In this case it will use KAFKA_URL environment variable or fallback to default `kafka://127.0.0.1:9092`. For better availability always specify several initial brokers: `10.0.1.1:9092,10.0.1.2:9092,10.0.1.3:9092`. The `/` prefix is optional.

### Disconnect / Timeout Handling
All network errors are handled by the library: producer will retry sending failed messages for configured amount of times, simple consumer and group consumer will try to reconnect to failed host, update metadata as needed as so on.

Additional connection options:

* `requestTimeout` - per-request cap in ms so a silent broker can't hang callers forever, set to 0 to disable. Defaults to 300000 (5 minutes).
* `maxFrameSize` - maximum accepted response frame size in bytes; a frame larger than this (or with a malformed negative length) force-disconnects the connection. Defaults to 100MB (matches the broker's `socket.request.max.bytes` default), or to `maxBytes` plus 1MB for a consumer whose `maxBytes` is larger than that. Raise it if a single record batch on the broker can be larger.

Fetched record batches are verified against their CRC-32C checksum, and legacy (pre-0.11) messages against their CRC-32 and their key and value lengths; a corrupted batch or message fails that partition's fetch (and is retried) rather than delivering corrupt data to the handler. A ShareConsumer also skips a batch holding a record outside the batch's offsets, which would otherwise make the partition's later records look already delivered.

### SSL
To connect to Kafka with [SSL endpoint enabled](http://kafka.apache.org/090/documentation.html#security_ssl) specify SSL certificate and key options to load cert/key from files or provide certificate/key directly as strings:

Loading certificate and key from file:

```javascript
var producer = new Kafka.Producer({
  connectionString: 'kafka://127.0.0.1:9093', // should match `listeners` SSL option in Kafka config
  ssl: {
    cert: '/path/to/client.crt',
    key: '/path/to/client.key'
  }
});
```

Specifying certificate and key directly as strings:

```javascript
var producer = new Kafka.Producer({
  connectionString: 'kafka://127.0.0.1:9093', // should match `listeners` SSL option in Kafka config
  ssl: {
    cert: '-----BEGIN CERTIFICATE-----\nMIIChTCCAe4C...............',
    key: '-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBA.......'
  }
});
```

Each of `cert`, `key` and `ca` is used as is when it contains a PEM header line (`-----BEGIN ...-----`), and read as a file path otherwise, so a file cert can be combined with an inline key.

To use TLS with a broker certificate signed by a publicly-trusted CA (no client certificate, no custom CA), explicitly enable TLS — it never silently falls back to plaintext:

```javascript
var producer = new Kafka.Producer({
  connectionString: 'kafka://broker.example.com:9093',
  ssl: true // or ssl: { enabled: true, ...other tls options }
});
```

Other Node.js SSL options are available such as `rejectUnauthorized`, `secureProtocol`, `ciphers`, etc. See Node.js `tls.createServer` method documentation for more details.

It is also possible to use `KAFKA_CLIENT_CERT` and `KAFKA_CLIENT_CERT_KEY` environment variables to specify SSL certificate and key:

```bash
KAFKA_URL=kafka://127.0.0.1:9093 KAFKA_CLIENT_CERT=./test/ssl/client.crt KAFKA_CLIENT_CERT_KEY=./test/ssl/client.key node producer.js
```

Or as text strings:

```bash
KAFKA_URL=kafka://127.0.0.1:9093 KAFKA_CLIENT_CERT=`cat ./test/ssl/client.crt` KAFKA_CLIENT_CERT_KEY=`cat ./test/ssl/client.key` node producer.js
```

Using a self signed certificate:

```javascript
Kafka.Producer({
  connectionString: 'kafka://127.0.0.1:9093', // should match `listeners` SSL option in Kafka config
  ssl: {
    ca: '/path/to/my-cert.crt' // or fs.readFileSync('my-cert.crt')
  }
});
```

It is also possible to use `KAFKA_CLIENT_CA` environment variable to specify a self signed SSL certificate:

```bash
KAFKA_URL=kafka://127.0.0.1:9093 KAFKA_CLIENT_CA=./test/ssl/my-cert.crt node producer.js
```

### Remapping Broker Addresses
Sometimes the advertised listener addresses for a Kafka cluster may be incorrect from the client,
such as when a Kafka farm is behind NAT or other network infrastructure. In this scenario it is
possible to pass a `brokerRedirection` option to the `Producer`, `SimpleConsumer` or `GroupConsumer`.

The value of the `brokerDirection` can be either:

  - A function returning a tuple of host (string) and port (integer), such as:

        brokerRedirection: function (host, port) {
            return {
                host: host + '.somesuffix.com', // Fully qualify
                port: port + 100,               // Port NAT
            }
        }

  - A simple map of connection strings to new connection strings, such as:

        brokerRedirection: {
            'some-host:9092': 'actual-host:9092',
            'kafka://another-host:9092': 'another-host:9093',
            'third-host:9092': 'kafka://third-host:9000'
        }

A common scenario for this kind of remapping is when a Kafka cluster exists within a Docker application, and the
internally advertised names needed for container to container communication do not correspond to the actual external
ports or addresses when connecting externally via other tools.

### Reconnection delay
In case of network error which prevents further operations __no-kafka__ will try to reconnect to Kafka brokers in a endless loop with the optionally progressive delay which can be configured with `reconnectionDelay` option.

## Logging

You can differentiate messages from several instances of producer/consumer by providing unique `clientId` in options:

```javascript
var consumer1 = new Kafka.GroupConsumer({
    clientId: 'group-consumer-1'
});
var consumer2 = new Kafka.GroupConsumer({
    clientId: 'group-consumer-2'
});
```
=>

```
2016-01-12T07:41:57.884Z INFO group-consumer-1 ....
2016-01-12T07:41:57.884Z INFO group-consumer-2 ....
```

Change the logging level:

```javascript
var consumer = new Kafka.GroupConsumer({
    clientId: 'group-consumer',
    logger: {
        logLevel: 1 // 0 - nothing, 1 - just errors, 2 - +warnings, 3 - +info, 4 - +debug, 5 - +trace
    }
});
```

Send log messages to Logstash server(s) via UDP:

```javascript
var consumer = new Kafka.GroupConsumer({
    clientId: 'group-consumer',
    logger: {
        logstash: {
            enabled: true,
            connectionString: '10.0.1.1:9999,10.0.1.2:9999',
            app: 'myApp-kafka-consumer'
        }
    }
});
```

You can overwrite the function that outputs messages to stdout/stderr:

```javascript
var consumer = new Kafka.GroupConsumer({
    clientId: 'group-consumer',
    logger: {
        logFunction: console.log
    }
});
```

## Known limitations

**A topic deleted and recreated under a running client.** Producers and consumers carry on without a restart once the brokers report the new topic. An idempotent send in flight fails with `UnknownTopicId`, and the next one starts a fresh producer epoch. A SimpleConsumer or GroupConsumer keeps its position, as the Java client does: if the new topic holds fewer records than that position, the fetch fails with OffsetOutOfRange and the consumer restarts at `recoveryOffset`; if it holds more, the records before the position are skipped. While brokers still disagree about the topic, the client follows the latest metadata reply, since Kafka's metadata doesn't say which of two topic IDs is newer. Stop consumers before recreating a topic they depend on.

**A topic ID a broker refused.** When a broker answers `UnknownTopicId` or `InconsistentTopicId` for a topic ID (for example while brokers run a Kafka 3.x binary with an inter-broker protocol below 2.8, or during the rolling restart that raises it), the client drops that ID and fetches the topic by name (Fetch v12) instead. Offset commits and fetches also go by name (v9) while a topic's ID is unknown. For 5 minutes it doesn't take the same ID back from metadata, so a broker still catching up isn't asked again on every round; after that, or as soon as metadata reports a different ID, topic-ID requests resume. Fetch by name reads the same records; only topic-ID checks, such as spotting a recreated topic, wait until then.

**ShareConsumer acknowledgements are best effort.** An acknowledgement is sent with the next fetch to the broker that delivered the record. It is dropped with a warning, and the record is delivered again once its lock expires, when the partition's leader changed or the broker left the cluster before it was sent, when the share session was lost and no fetch goes to that broker any more, when the member was replaced, or when `end()` reached its deadline. Handlers must tolerate redelivery.

**A broker that stops answering.** A consumer's fetch round waits for every broker it asked. A broker that goes silent without closing its connection holds up the next round until `requestTimeout` (5 minutes by default). Lower `requestTimeout` if that matters.

**`end()` during a group join.** `GroupConsumer.end()` waits up to `sessionTimeout` for a join that is in flight, so that it can leave. If the join is never answered, the member stays in the group until its session times out.

**Old message formats in share groups.** A record in the pre-0.11 format that cannot be decoded is skipped. The broker delivers it again and archives it at the delivery limit.

## Topic Creation

There is no Kafka API call to create a topic. Kafka supports auto creating of topics when their metadata is first requested (`auto.create.topic` option) but the topic is created with all default parameters, which is useless. There is no way to be notified when the topic has been created, so the library will need to ping the server with some interval. There is also no way to be notified of any error for this operation. For this reason, having no guarantees, __no-kafka__ won't provide topic creation method until there will be a specific Kafka API call to create/manage topics.

## License: [MIT](https://github.com/oleksiyk/kafka/blob/master/LICENSE)

[badge-license]: https://img.shields.io/badge/License-MIT-green.svg
[license]: https://github.com/oleksiyk/kafka/blob/master/LICENSE
[badge-travis]: https://api.travis-ci.org/oleksiyk/kafka.svg?branch=master
[travis]: https://travis-ci.org/oleksiyk/kafka
[badge-coverage]: https://codeclimate.com/github/oleksiyk/kafka/badges/coverage.svg
[coverage]: https://codeclimate.com/github/oleksiyk/kafka/coverage
[badge-david-deps]: https://david-dm.org/oleksiyk/kafka.svg
[david-deps]: https://david-dm.org/oleksiyk/kafka
[badge-david-dev-deps]: https://david-dm.org/oleksiyk/kafka/dev-status.svg
[david-dev-deps]: https://david-dm.org/oleksiyk/kafka#info=devDependencies
[badge-bithound-code]: https://www.bithound.io/github/oleksiyk/kafka/badges/code.svg
[bithound-code]: https://www.bithound.io/github/oleksiyk/kafka
[badge-bithound-overall]: https://www.bithound.io/github/oleksiyk/kafka/badges/score.svg
[bithound-overall]: https://www.bithound.io/github/oleksiyk/kafka
[badge-bithound-deps]: https://www.bithound.io/github/oleksiyk/kafka/badges/dependencies.svg
[bithound-deps]: https://www.bithound.io/github/oleksiyk/kafka/master/dependencies/npm
[badge-bithound-dev-deps]: https://www.bithound.io/github/oleksiyk/kafka/badges/devDependencies.svg
[bithound-dev-deps]: https://www.bithound.io/github/oleksiyk/kafka/master/dependencies/npm
