'use strict';

var utils        = require('./utils');
var Client       = require('./client');
var Kafka        = require('./index');
var errors       = require('./errors');
var promiseUtils = require('./promise-utils');

function BaseConsumer(options) {
    this.options = utils.defaultsDeep(options || {}, {
        maxWaitTime: 100,
        idleTimeout: 1000, // delay before the next fetch after an idle, failed or errored round
        minBytes: 1,
        maxBytes: 1024 * 1024,
        recoveryOffset: Kafka.LATEST_OFFSET,
        handlerConcurrency: 10,
        isolationLevel: 0
    });

    this.idleTimeout = this.options.idleTimeout;
    this.client = new Client(this.options);

    this.subscriptions = {};
    this._closed = false;
    this._fetchRound = 0; // which of a broker's partitions goes first in a fetch
    this._stuck = {}; // "topic:partition" -> { offset, count }: failures in a row at one offset
}

module.exports = BaseConsumer;

/**
 * Initialize BaseConsumer
 *
 * @return {Prommise}
 */
BaseConsumer.prototype.init = function () {
    var self = this;
    return this.client.init().then(function () {
        // the fetch loop self-perpetuates; a second init() must not double it
        if (!self._closed && !self._fetchStarted) {
            self._fetchStarted = true;
            self._fetchPromise = self._fetch();
        }
    });
};

BaseConsumer.prototype._fetch = function () {
    var self = this, progressed = false, errored = false;

    return Promise.resolve().then(function () {
        var subs = Object.keys(self.subscriptions), data = {}, sent = {}, i, entry, leaderSubs, topics, list, j, k;
        var refreshes = Object.create(null); // a topic's metadata refresh, shared by its partitions this round
        for (i = 0; i < subs.length; i++) {
            entry = self.subscriptions[subs[i]];
            if (entry.paused) { continue; }
            sent[subs[i]] = entry;
            (data[entry.leader] = data[entry.leader] || []).push(entry);
        }
        // each broker's partitions as [{topicName, partitions}], starting one further each round: a
        // broker fills a response in request order, so a backlogged first partition took all of it
        leaderSubs = Object.keys(data);
        for (i = 0; i < leaderSubs.length; i++) {
            list = data[leaderSubs[i]];
            k = self._fetchRound % list.length;
            topics = Object.create(null); // keyed by topic name
            data[leaderSubs[i]] = [];
            for (j = 0; j < list.length; j++) {
                entry = list[(j + k) % list.length];
                if (!topics[entry.topic]) {
                    topics[entry.topic] = { topicName: entry.topic, partitions: [] };
                    data[leaderSubs[i]].push(topics[entry.topic]);
                }
                topics[entry.topic].partitions.push(entry);
            }
        }
        self._fetchRound++;

        if (Object.keys(data).length === 0) {
            return null;
        }

        return self.client.fetchRequest(data).then(function (results) {
            return promiseUtils.mapConcurrent(results, function (p) {
                var s = self.subscriptions[p.topic + ':' + p.partition], nextOffset;
                if (!s || s !== sent[p.topic + ':' + p.partition]) {
                    // unsubscribed, or re-subscribed (e.g. by a rebalance) at another offset,
                    // while we were polling: this response belongs to the old entry
                    return null;
                }
                // KIP-392: if broker suggests a preferred read replica, update the leader
                if (p.preferredReadReplica >= 0 && p.preferredReadReplica !== s.leader &&
                    self.client.brokerConnections[p.preferredReadReplica]) {
                    s.leader = p.preferredReadReplica;
                }
                if (p.error) {
                    errored = true;
                    return self._partitionError(p.error, p.topic, p.partition, refreshes);
                }
                // RecordBatch fetches report nextOffset (past markers, aborted and
                // compacted records); legacy MessageSet fetches don't
                nextOffset = p.nextOffset;
                if (nextOffset === undefined) {
                    nextOffset = p.messageSet.length ? p.messageSet[p.messageSet.length - 1].offset + 1 : s.offset;
                }
                if (!p.messageSet.length && nextOffset > s.offset) {
                    s.offset = nextOffset; // nothing deliverable (e.g. only a transaction marker)
                    progressed = true;
                }
                if (p.messageSet.length) {
                    s.paused = true;
                    return s.handler(p.messageSet, p.topic, p.partition, p.highwaterMarkOffset)
                    .then(function () {
                        // only advance the entry this handler ran for, not a newer one under the same key
                        if (self.subscriptions[p.topic + ':' + p.partition] === s) {
                            progressed = progressed || nextOffset > s.offset;
                            s.offset = nextOffset; // advance offset position
                        }
                    }, function (err) {
                        // the offset is NOT advanced on handler failure — the batch
                        // will be redelivered on the next fetch (at-least-once), after idleTimeout
                        errored = true;
                        self._noProgress(p.topic + ':' + p.partition, s, err,
                            ['Handler for', p.topic + ':' + p.partition, 'failed with', err, '- batch will be redelivered']);
                    })
                    .then(function () {
                        if (self.subscriptions[p.topic + ':' + p.partition] === s) {
                            s.paused = false;
                        }
                    });
                }
                return null;
            }, self.options.handlerConcurrency);
        });
    })
    .catch(function (err) {
        errored = true;
        self.client.error(err);
    })
    .then(function () {
        if (self._closed) { return; }
        // a round that moved an offset forward fetches again at once, as Java's poll() does (the
        // broker waits maxWaitTime when there is nothing): sleeping after a full round capped a
        // consumer at a response per idleTimeout. An idle, failed or errored round waits
        self._fetchTimeout = setTimeout(function () {
            if (self._closed) { return; }
            self._fetchPromise = self._fetch();
        }, progressed && !errored ? 0 : self.idleTimeout);
    });
};

BaseConsumer.prototype._partitionError = function (err, topic, partition, refreshes) {
    var self = this, key = topic + ':' + partition;

    var s = self.subscriptions[key];

    if (err.code === 'OffsetOutOfRange') { // update partition offset to options.recoveryOffset
        self.client.warn('Updating offset because of OffsetOutOfRange error for', topic + ':' + partition);
        return self.client.getPartitionOffset(s.leader, topic, partition, self.options.recoveryOffset).then(function (offset) {
            s.offset = offset;
        });
    } else if (err.code === 'MessageSizeTooLarge') {
        self.client.warn('Received MessageSizeTooLarge error for', topic + ':' + partition,
            'which means maxBytes option value (' + s.maxBytes + ') is too small to fit the message at offset', s.offset);
        s.offset += 1;
        return null;
    /* istanbul ignore next */
    } else if (/UnknownTopicOrPartition|NotLeaderForPartition|LeaderNotAvailable|FencedLeaderEpoch|UnknownTopicId|InconsistentTopicId/.test(err.code)) {
        self.client.debug('Received', err.code, 'error for', topic + ':' + partition);
        return self._updateSubscription(topic, partition, refreshes);
    /* istanbul ignore next */
    } else if (err instanceof errors.NoKafkaConnectionError) {
        self.client.debug('Received', err.toString(), 'for', topic + ':' + partition);
        return self._updateSubscription(topic, partition, refreshes).catch(function (e) {
            if (e instanceof errors.NoKafkaConnectionError) {
                // throttle re-connection attempts (if options.idleTimeout is < 1000ms)
                self.idleTimeout = 1000;
                return;
            }
            throw e;
        });
    }
    // an error with no recovery of its own (a batch that can't be decompressed or decoded, say) is
    // retried at the same offset every idleTimeout, for as long as it lasts: the partition makes no progress
    self._noProgress(key, s, err.code || err, ['Received', err.code || err, 'error for', key]);
    return self._updateSubscription(topic, partition, refreshes);
};

// A failure that leaves the partition at the same offset (an error with no recovery of its own, or a handler
// that rejects: its batch is redelivered): a warning each time, and an error every 5th time in a row at that
// offset so an alert can catch a partition that makes no progress
BaseConsumer.prototype._noProgress = function (key, s, reason, warning) {
    var stuck = this._stuck[key];

    if (!stuck || stuck.offset !== (s && s.offset)) {
        stuck = this._stuck[key] = { offset: s && s.offset, count: 0 };
    }
    stuck.count++;
    if (stuck.count % 5 === 0) {
        this.client.error('Partition', key, 'is stuck at offset', stuck.offset + ':', 'failed', stuck.count, 'times in a row with',
            reason);
    } else {
        this.client.warn.apply(this.client, warning);
    }
};

/* istanbul ignore next */
BaseConsumer.prototype._updateSubscription = function (topic, partition, refreshes) {
    var self = this, refresh, key = topic + ':' + partition, s = self.subscriptions[key];

    // one refresh per topic per fetch round: its partitions fail together after a leader moves
    refresh = refreshes ? (refreshes[topic] = refreshes[topic] || self.client.updateMetadata([topic])) : self.client.updateMetadata([topic]);
    return refresh.then(function () {
        var options;
        if (!s || self.subscriptions[key] !== s) { return null; }

        options = s.offset !== undefined ? { offset: s.offset, maxBytes: s.maxBytes } : s.options;
        return self._subscribePartition(topic, partition, options, s.handler, s)
        .catch(function (err) {
            self.client.error('Failed to re-subscribe to', topic + ':' + partition, err);
        });
    })
    .then(function (r) {
        self.idleTimeout = self.options.idleTimeout;
        return r;
    });
};

/**
 * Get offset for specified topic/partition and time
 *
 * @param  {String} topic
 * @param  {Number} partition
 * @param  {Number} time      Time in ms or two specific values: Kafka.EARLIEST_OFFSET and Kafka.LATEST_OFFSET
 * @return {Promise}
 */
BaseConsumer.prototype.offset = function (topic, partition, time) {
    var self = this;

    partition = partition || 0;

    return self.client.findLeader(topic, partition).then(function (leader) {
        return self.client.getPartitionOffset(leader, topic, partition, time);
    });
};


/**
 * Subscribe to topic/partition
 * @param  {String} topic
 * @param  {Array} [partitions]
 * @param  {Object} [options] { maxBytes, offset, time }
 * @param  {Function} handler
 * @return {Promise}
 */
BaseConsumer.prototype.subscribe = function (topic, partitions, options, handler) {
    var self = this;

    if (typeof partitions === 'function') {
        handler = partitions;
        partitions = [];
        options = {};
    } else if (typeof options === 'function') {
        handler = options;
        if (typeof partitions === 'object' && partitions !== null && !Array.isArray(partitions)) {
            options = partitions;
            partitions = [];
        } else {
            options = {};
        }
    }

    if (typeof handler !== 'function') {
        return Promise.reject(new Error('Missing data handler for subscription'));
    }

    if (!Array.isArray(partitions)) {
        partitions = [partitions];
    }

    if (partitions.length === 0) {
        partitions = self.client.getTopicPartitions(topic).then(function (parts) {
            return parts.map(function (p) { return p.partitionId; });
        });
    }

    return Promise.resolve(partitions).then(function (parts) {
        // wrap handler so it always returns a Promise
        var originalHandler = handler;
        if (!originalHandler._promiseWrapped) {
            handler = function () {
                try {
                    return Promise.resolve(originalHandler.apply(this, arguments));
                } catch (e) {
                    return Promise.reject(e);
                }
            };
            handler._promiseWrapped = true;
        }

        return Promise.all(parts.map(function (partition) {
            return self._subscribePartition(topic, partition, options, handler);
        }));
    });
};

BaseConsumer.prototype._subscribePartition = function (topic, partition, options, handler, previous) {
    var self = this, key = topic + ':' + partition;

    function _set(leader, offset) {
        // A refresh can finish after a rebalance revoked or replaced the subscription.
        if (previous && self.subscriptions[key] !== previous) { return undefined; }
        self.subscriptions[key] = {
            topic: topic, partition: partition, leader: leader, handler: handler,
            offset: offset, maxBytes: options.maxBytes || self.options.maxBytes
        };
        if (leader === -1) {
            self.subscriptions[key].options = options; // retry on the next fetch
        } else {
            self.client.debug('Subscribed to', key, 'offset', offset, 'leader', self.client.leaderServer(leader));
        }
        return offset;
    }

    return self.client.findLeader(topic, partition).then(function (leader) {
        if (options.offset >= 0) {
            return _set(leader, options.offset);
        }
        return self.client.getPartitionOffset(leader, topic, partition, options.time).then(function (offset) {
            return _set(leader, offset);
        });
    }).catch(function (err) {
        if (err && err.code === 'LeaderNotAvailable') {
            return _set(-1);
        }
        throw err;
    });
};

/**
 * Resolve the leader (and offset, when not given) for one partition and store its subscription.
 *
 * With `expected`, this is a re-subscribe of that existing entry, and the result is applied only if
 * `self.subscriptions` still holds that same entry once the lookups resolve. Both lookups are
 * asynchronous, and a rebalance can unsubscribe the partition — or hand it to another member —
 * while they are in flight. Storing unconditionally would resurrect the revoked partition at its
 * old position, and nothing would remove it again: the group's revoke diff is computed from the
 * assignment, not from `subscriptions`, so this member would keep fetching and committing a
 * partition its new owner is consuming too. Seen in production during a rolling broker restart,
 * where fetches fail with NotLeaderForPartition at the same time as the coordinator moves.
 *
 * An `expected` entry that already has an offset is refreshed in place (only its leader changes)
 * rather than replaced. The fetch loop is not guaranteed to wait for the re-subscribe: mapConcurrent
 * fails fast, so one partition's error-recovery rejecting starts the next fetch round while
 * another's is still pending. That round can advance this entry's offset and pause it for a running
 * handler, and replacing the entry would rewind it to the offset captured when the re-subscribe
 * began and clear `paused`, re-delivering the batch concurrently. Refreshing in place keeps the
 * current offset, `paused`, `maxBytes` and handler.
 *
 * @param  {String}   topic
 * @param  {Number}   partition
 * @param  {Object}   options   { maxBytes, offset, time }
 * @param  {Function} handler   already wrapped to return a Promise
 * @param  {Object}   [expected] the subscription entry being refreshed
 * @return {Promise}
 */
BaseConsumer.prototype._subscribePartition = function (topic, partition, options, handler, expected) {
    var self = this, key = topic + ':' + partition,
        // An entry that already tracks a position is refreshed in place rather than replaced.
        inPlace = expected !== undefined && expected.offset !== undefined;

    // True when this is a re-subscribe and the entry it was started for is no longer current.
    function _stale() {
        if (expected !== undefined && self.subscriptions[key] !== expected) {
            self.client.debug('Dropping re-subscribe of', key, '- it was unsubscribed or replaced meanwhile');
            return true;
        }
        return false;
    }

    function _store(entry) {
        if (_stale()) { return false; }
        self.subscriptions[key] = entry;
        return true;
    }

    function _subscribe(leader, offset) {
        if (inPlace) {
            if (_stale()) { return offset; }
            expected.leader = leader;
            self.client.debug('Refreshed', key, 'offset', expected.offset, 'leader', self.client.leaderServer(leader));
            return expected.offset;
        }
        if (_store({
            topic: topic,
            partition: partition,
            offset: offset,
            leader: leader,
            maxBytes: options.maxBytes || self.options.maxBytes,
            handler: handler
        })) {
            self.client.debug('Subscribed to', key, 'offset', offset, 'leader', self.client.leaderServer(leader));
        }
        return offset;
    }

    return self.client.findLeader(topic, partition).then(function (leader) {
        if (options.offset >= 0) {
            return _subscribe(leader, options.offset);
        }
        return self.client.getPartitionOffset(leader, topic, partition, options.time).then(function (offset) {
            return _subscribe(leader, offset);
        });
    })
    .catch(function (err) {
        if (err && err.code === 'LeaderNotAvailable') {
            // these subscriptions will be retried on each _fetch()
            if (inPlace) {
                // Keep the entry's offset, paused state and maxBytes; only the leader is unknown.
                // The next _fetch fails against leader -1 and retries through _updateSubscription.
                if (!_stale()) { expected.leader = -1; }
                return;
            }
            _store({
                topic: topic,
                partition: partition,
                options: options,
                leader: -1,
                handler: handler
            });
            return;
        }
        throw err;
    });
};

/**
 * Currently subscribed partitions, parsed from the `topic:partition` keys of `self.subscriptions`.
 * Kafka topic names cannot contain ':', so splitting the key is safe.
 *
 * @return {Array} [{topic, partition}, ...]
 */
BaseConsumer.prototype._subscribedPartitions = function () {
    return Object.keys(this.subscriptions).map(function (key) {
        var parts = key.split(':');
        return { topic: parts[0], partition: Number(parts[1]) };
    });
};

/**
 * Unsubscribe from topic/partition
 *
 * @param  {String} topic
 * @param  {Array} partitions
 * @return {Promise}
 */
BaseConsumer.prototype.unsubscribe = function (topic, partitions) {
    var self = this;

    if (partitions === undefined) {
        partitions = [];
    }

    if (!Array.isArray(partitions)) {
        partitions = [partitions];
    }

    if (partitions.length === 0) {
        Object.keys(self.subscriptions).forEach(function (key) {
            if (self.subscriptions[key].topic === topic) { delete self.subscriptions[key]; }
        });
        return Promise.resolve();
    }

    partitions.forEach(function (partition) {
        delete self.subscriptions[topic + ':' + partition];
    });
    return Promise.resolve();
};

BaseConsumer.prototype.end = function () {
    var self = this;

    self.subscriptions = {};
    self._closed = true;
    clearTimeout(self._fetchTimeout);

    return self.client.end();
};
