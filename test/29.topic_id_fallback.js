'use strict';

/* global describe, it, beforeEach, sinon */

// lib/client and lib/index require each other: load the package entry first, or a later test file's
// Producer finds a half-built Client
var Kafka        = require('../lib'); // eslint-disable-line no-unused-vars
var Protocol     = require('../lib/protocol');
var Client       = require('../lib/client');
var BaseConsumer = require('../lib/base_consumer');
var globals      = require('../lib/protocol/globals');

// Kafka 3.x binary with IBP still pinned below 2.8 (rolling upgrade window 1) offers Fetch v16,
// but topics have no topic IDs yet, so v13+ requests must not be sent.
describe('Fetch topic ID fallback (IBP < 2.8)', function () {
    var protocol, client, warnings;

    function fakeConnection(fetchMax, respond) {
        var conn = { apiVersions: {}, sentVersions: [], equal: function () { return true; }, close: function () {} };
        conn.apiVersions[globals.API_KEYS.FetchRequest] = { min: 0, max: fetchMax };
        conn.send = function (correlationId, buffer) {
            var apiVersion = buffer.readInt16BE(2);
            conn.sentVersions.push(apiVersion);
            return Promise.resolve(respond(correlationId, apiVersion));
        };
        return conn;
    }

    function fetchResponseV12(correlationId, errorCode) {
        var writer = protocol.write();
        writer.Int32BE(correlationId);
        writer.TaggedFields();
        writer.Int32BE(0);         // throttleTime
        writer.Int16BE(errorCode); // top-level errorCode
        writer.Int32BE(0);         // sessionId
        writer.compactArray([], function () {});
        writer.TaggedFields();
        return writer.result;
    }

    // partitionErrorCode undefined = no partitions in the topic, else one partition 0 with that error code
    function fetchResponseV16(correlationId, topicId, partitionErrorCode) {
        var writer = protocol.write();
        writer.Int32BE(correlationId);
        writer.TaggedFields();
        writer.Int32BE(0); // throttleTime
        writer.Int16BE(0); // errorCode
        writer.Int32BE(0); // sessionId
        writer.compactArray([1], function () {
            this.uuid(topicId);
            this.compactArray(partitionErrorCode === undefined ? [] : [1], function () {
                this.Int32BE(0);                  // partition
                this.Int16BE(partitionErrorCode); // errorCode
                this.Int64BE(0);                  // highwaterMarkOffset
                this.Int64BE(0);                  // lastStableOffset
                this.Int64BE(0);                  // logStartOffset
                this.compactArray([], function () {});
                this.Int32BE(-1);                 // preferredReadReplica
                this.UVarint(0);                  // records: null
                this.TaggedFields();
            });
            this.TaggedFields();
        });
        writer.TaggedFields();
        return writer.result;
    }

    function request(topicName) {
        return { 1: [{ topicName: topicName, partitions: [{ partition: 0, offset: 0, maxBytes: 1024 }] }] };
    }

    beforeEach(function () {
        protocol = new Protocol({ bufferSize: 256 * 1024 });
        warnings = [];
        client = new Client({
            connectionString: '127.0.0.1:9092',
            logger: { logFunction: { warn: function () { warnings.push([].slice.call(arguments).join(' ')); } } }
        });
    });

    describe('_capVersionForTopicIds', function () {
        it('should keep a version below the first topic ID version', function () {
            client._capVersionForTopicIds(11, 13, [{ topicName: 'my-topic' }]).should.equal(11);
        });

        it('should fall back to the last name-based version when a topic ID is unknown', function () {
            client._capVersionForTopicIds(16, 13, [{ topicName: 'my-topic' }]).should.equal(12);
        });

        it('should keep the version when every topic ID is known', function () {
            client.topicIds['my-topic'] = '550e8400-e29b-41d4-a716-446655440000';
            client._capVersionForTopicIds(16, 13, [{ topicName: 'my-topic' }]).should.equal(16);
        });

        it('should fall back when only some topic IDs are known', function () {
            client.topicIds['known-topic'] = '550e8400-e29b-41d4-a716-446655440000';
            client._capVersionForTopicIds(16, 13, [{ topicName: 'known-topic' }, { topicName: 'other-topic' }])
                .should.equal(12);
        });
    });

    describe('fetchRequest version choice', function () {
        it('should send Fetch v12 to a v16 broker when the topic ID is unknown', function () {
            var conn = fakeConnection(16, function (cid) { return fetchResponseV12(cid, 0); });
            client.brokerConnections[1] = conn;

            return client.fetchRequest(request('my-topic')).then(function () {
                conn.sentVersions.should.eql([12]);
            });
        });

        it('should send Fetch v16 when the topic ID is known', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            var conn = fakeConnection(16, function (cid) { return fetchResponseV16(cid, topicId); });
            client.brokerConnections[1] = conn;
            client.topicIds['my-topic'] = topicId;
            client.topicNames[topicId] = 'my-topic';

            return client.fetchRequest(request('my-topic')).then(function () {
                conn.sentVersions.should.eql([16]);
                warnings.length.should.equal(0);
            });
        });

        it('should not change the version for an old broker (Kafka 2.6, Fetch max v11)', function () {
            var conn = fakeConnection(11, function () { throw new Error('stop after send'); });
            client.brokerConnections[1] = conn;

            return client.fetchRequest(request('my-topic')).then(function () {
                throw new Error('expected the fake send to fail');
            }, function () {
                conn.sentVersions.should.eql([11]);
            });
        });
    });

    describe('fetchRequest error handling', function () {
        it('should pass a top-level error to every partition and log it', function () {
            client.brokerConnections[1] = fakeConnection(12, function (cid) { return fetchResponseV12(cid, 42); });

            return client.fetchRequest(request('my-topic')).then(function (results) {
                results.length.should.equal(1);
                results[0].topic.should.equal('my-topic');
                results[0].partition.should.equal(0);
                results[0].error.code.should.equal('InvalidRequest');
                warnings.length.should.equal(1);
                warnings[0].should.contain('refused');
            });
        });

        it('should log a v13+ response topic whose ID cannot be resolved', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            client.brokerConnections[1] = fakeConnection(16, function (cid) { return fetchResponseV16(cid, null); });
            client.topicIds['my-topic'] = topicId;

            return client.fetchRequest(request('my-topic')).then(function (results) {
                results.length.should.equal(0);
                warnings.length.should.equal(1);
                warnings[0].should.contain('unknown topic ID');
            });
        });

        it('should map the response by the ID this request sent, even if the cache changed meanwhile', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            client.brokerConnections[1] = fakeConnection(16, function (cid) {
                client._forgetTopicId('my-topic'); // metadata refresh dropped the ID while the fetch was in flight
                return fetchResponseV16(cid, topicId, 0);
            });
            client.topicIds['my-topic'] = topicId;
            client.topicNames[topicId] = 'my-topic';

            return client.fetchRequest(request('my-topic')).then(function (results) {
                results.length.should.equal(1);
                results[0].topic.should.equal('my-topic');
                warnings.length.should.equal(0);
            });
        });

        it('should forget a cached topic ID the broker does not know, so the next fetch uses v12', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            var conn = fakeConnection(16, function (cid, apiVersion) {
                return apiVersion === 16 ? fetchResponseV16(cid, topicId, 100) : fetchResponseV12(cid, 0);
            });
            client.brokerConnections[1] = conn;
            client.topicIds['my-topic'] = topicId;
            client.topicNames[topicId] = 'my-topic';

            return client.fetchRequest(request('my-topic')).then(function (results) {
                results[0].topic.should.equal('my-topic');
                results[0].error.code.should.equal('UnknownTopicId');
                (client.topicIds['my-topic'] === undefined).should.equal(true);
                return client.fetchRequest(request('my-topic'));
            }).then(function () {
                conn.sentVersions.should.eql([16, 12]);
            });
        });

        it('should forget the topic IDs a fetch sent when the broker refuses it whole with UnknownTopicId', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            var conn = fakeConnection(16, function (cid, apiVersion) {
                return fetchResponseV12(cid, apiVersion === 16 ? 100 : 0);
            });
            client.brokerConnections[1] = conn;
            client.topicIds['my-topic'] = topicId;
            client.topicNames[topicId] = 'my-topic';

            return client.fetchRequest(request('my-topic')).then(function (results) {
                results[0].error.code.should.equal('UnknownTopicId');
                (client.topicIds['my-topic'] === undefined).should.equal(true);
                client.refusedTopicIds['my-topic'].topicId.should.equal(topicId);
                return client.fetchRequest(request('my-topic'));
            }).then(function () {
                conn.sentVersions.should.eql([16, 12]);
            });
        });

        it('should keep a newer topic ID cached while a fetch with the old ID was in flight', function () {
            var oldId = '550e8400-e29b-41d4-a716-446655440000';
            var newId = '660e8400-e29b-41d4-a716-446655440001';
            client.brokerConnections[1] = fakeConnection(16, function (cid) {
                // metadata refresh learned the recreated topic's ID while the fetch was in flight
                client.topicIds['my-topic'] = newId;
                client.topicNames[newId] = 'my-topic';
                return fetchResponseV16(cid, oldId, 103);
            });
            client.topicIds['my-topic'] = oldId;
            client.topicNames[oldId] = 'my-topic';

            return client.fetchRequest(request('my-topic')).then(function (results) {
                results[0].error.code.should.equal('InconsistentTopicId');
                client.topicIds['my-topic'].should.equal(newId);
                (client.refusedTopicIds['my-topic'] === undefined).should.equal(true);
            });
        });
    });

    function metadataWith(topicId) {
        return {
            broker: [{ nodeId: 1, host: '127.0.0.1', port: 9092 }],
            topicMetadata: [{ topicName: 'my-topic', topicId: topicId, partitionMetadata: [{ partitionId: 0, leader: 1 }] }]
        };
    }

    describe('metadata topic ID cache', function () {
        beforeEach(function () {
            client.brokerConnections[1] = { equal: function () { return true; }, apiVersions: {}, close: function () {} };
        });

        it('should cache a topic ID returned by metadata', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            client.metadataRequest = function () { return Promise.resolve(metadataWith(topicId)); };

            return client.updateMetadata(['my-topic']).then(function () {
                client.topicIds['my-topic'].should.equal(topicId);
                client.topicNames[topicId].should.equal('my-topic');
            });
        });

        it('should forget a cached topic ID when metadata returns none (IBP back below 2.8)', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            client.topicIds['my-topic'] = topicId;
            client.topicNames[topicId] = 'my-topic';
            client.metadataRequest = function () { return Promise.resolve(metadataWith(null)); };

            return client.updateMetadata(['my-topic']).then(function () {
                (client.topicIds['my-topic'] === undefined).should.equal(true);
                (client.topicNames[topicId] === undefined).should.equal(true);
                client._capVersionForTopicIds(16, 13, [{ topicName: 'my-topic' }]).should.equal(12);
            });
        });

        it('should ask metadata v12 by topic name only, even with a cached topic ID', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            var sent;
            var conn = { apiVersions: {} };
            conn.apiVersions[globals.API_KEYS.MetadataRequest] = { min: 0, max: 12 };
            client.initialBrokers = [conn];
            client.topicIds['my-topic'] = topicId;
            client._sendToAnyBroker = function (correlationId, buffer) {
                sent = buffer;
                return Promise.resolve();
            };

            return client.metadataRequest(['my-topic']).then(function () {
                sent.readInt16BE(2).should.equal(12);
                sent.indexOf(Buffer.from(topicId.replace(/-/g, ''), 'hex')).should.equal(-1);
                sent.indexOf(Buffer.from('my-topic')).should.be.above(-1);
            });
        });

        it('should not cache again a topic ID a broker refused', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            client.topicIds['my-topic'] = topicId;
            client.topicNames[topicId] = 'my-topic';
            client._forgetTopicId('my-topic', true);
            client.metadataRequest = function () { return Promise.resolve(metadataWith(topicId)); };

            return client.updateMetadata(['my-topic']).then(function () {
                (client.topicIds['my-topic'] === undefined).should.equal(true);
                client._capVersionForTopicIds(16, 13, [{ topicName: 'my-topic' }]).should.equal(12);
            });
        });

        it('should cache a different topic ID after a refused one (topic re-created)', function () {
            var oldId = '550e8400-e29b-41d4-a716-446655440000';
            var newId = '660e8400-e29b-41d4-a716-446655440000';
            client.topicIds['my-topic'] = oldId;
            client._forgetTopicId('my-topic', true);
            client.metadataRequest = function () { return Promise.resolve(metadataWith(newId)); };

            return client.updateMetadata(['my-topic']).then(function () {
                client.topicIds['my-topic'].should.equal(newId);
                (client.refusedTopicIds['my-topic'] === undefined).should.equal(true);
            });
        });

        it('should cache a refused topic ID again once the refusal has expired', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            client.topicIds['my-topic'] = topicId;
            client._forgetTopicId('my-topic', true);
            client.refusedTopicIds['my-topic'].until.should.be.above(Date.now() + 4 * 60 * 1000);
            client.refusedTopicIds['my-topic'].until = Date.now() - 1; // 5 minutes later
            client.metadataRequest = function () { return Promise.resolve(metadataWith(topicId)); };

            return client.updateMetadata(['my-topic']).then(function () {
                client.topicIds['my-topic'].should.equal(topicId);
                (client.refusedTopicIds['my-topic'] === undefined).should.equal(true);
            });
        });

        it('should send metadata at the highest version every broker supports (mid rolling upgrade)', function () {
            var sent;
            var upgraded = { apiVersions: {} }, old = { apiVersions: {} };
            upgraded.apiVersions[globals.API_KEYS.MetadataRequest] = { min: 0, max: 12 }; // Kafka 3.9.2
            old.apiVersions[globals.API_KEYS.MetadataRequest] = { min: 0, max: 9 };       // Kafka 2.6.3
            client.initialBrokers = [upgraded];
            client.brokerConnections[2] = old; // a data connection _sendToAnyBroker also uses
            client._sendToAnyBroker = function (correlationId, buffer) {
                sent = buffer;
                return Promise.resolve();
            };

            return client.metadataRequest(['my-topic']).then(function () {
                sent.readInt16BE(2).should.equal(9);
            });
        });
    });

    describe('offset requests (v10 names topics by ID)', function () {
        function coordinator(apiKey) {
            var conn = { apiVersions: {}, sentVersions: [] };
            conn.apiVersions[apiKey] = { min: 0, max: 10 };
            conn.send = function (correlationId, buffer) {
                conn.sentVersions.push(buffer.readInt16BE(2));
                return Promise.reject(new Error('stop after the request is built'));
            };
            client._findGroupCoordinator = function () { return Promise.resolve(conn); };
            return conn;
        }

        function commit() {
            return client.offsetCommitRequestV2('my-group', 'member-1', 1, [
                { topicName: 'my-topic', partitions: [{ partition: 0, offset: 5, metadata: null }] }
            ]).catch(function () {});
        }

        function fetchOffsets() {
            return client.offsetFetchRequestV1('my-group', [{ topicName: 'my-topic', partitions: [0] }]).catch(function () {});
        }

        it('should commit by name (v9) when the topic ID is unknown or was refused', function () {
            var conn = coordinator(globals.API_KEYS.OffsetCommitRequest);

            return commit().then(function () {
                conn.sentVersions.should.eql([9]);
            });
        });

        it('should commit by ID (v10) when the topic ID is known', function () {
            var conn = coordinator(globals.API_KEYS.OffsetCommitRequest);
            client.topicIds['my-topic'] = '550e8400-e29b-41d4-a716-446655440000';

            return commit().then(function () {
                conn.sentVersions.should.eql([10]);
            });
        });

        it('should fetch offsets by name (v9) when the topic ID is unknown, by ID (v10) when known', function () {
            var conn = coordinator(globals.API_KEYS.OffsetFetchRequest);

            return fetchOffsets().then(function () {
                client.topicIds['my-topic'] = '550e8400-e29b-41d4-a716-446655440000';
                return fetchOffsets();
            }).then(function () {
                conn.sentVersions.should.eql([9, 10]);
            });
        });
    });

    describe('error codes', function () {
        it('should name UnknownTopicId (100) and InconsistentTopicId (103)', function () {
            var errors = require('../lib/errors');
            errors.byCode(100).code.should.equal('UnknownTopicId');
            errors.byCode(103).code.should.equal('InconsistentTopicId');
        });
    });

    describe('consumer recovery', function () {
        it('should refresh metadata and re-subscribe when a fetch returns a partition error', function () {
            var consumer = Object.create(BaseConsumer.prototype);
            var errors = require('../lib/errors');

            consumer.options = { handlerConcurrency: 10, idleTimeout: 1000 };
            consumer.idleTimeout = 1000;
            consumer._fetchRound = 0;
            consumer._stuck = {};
            consumer.subscriptions = { 'my-topic:0': { topic: 'my-topic', partition: 0, leader: 1, offset: 5 } };
            consumer.client = {
                fetchRequest: sinon.stub().returns(Promise.resolve([
                    { topic: 'my-topic', partition: 0, error: errors.byName('InvalidRequest') }
                ])),
                warn: sinon.spy(),
                debug: sinon.spy(),
                error: sinon.spy()
            };
            consumer._updateSubscription = sinon.stub().returns(Promise.resolve(null));

            return consumer._fetch().then(function () {
                consumer._closed = true;
                clearTimeout(consumer._fetchTimeout);
                consumer._updateSubscription.should.have.been.calledWith('my-topic', 0);
                consumer.client.warn.callCount.should.equal(1);
            });
        });

        it('should refresh quietly on UnknownTopicId, never as a stuck partition', function () {
            var consumer = Object.create(BaseConsumer.prototype);
            var errors = require('../lib/errors');
            var round = 0;

            consumer.options = { handlerConcurrency: 10, idleTimeout: 1000 };
            consumer.idleTimeout = 1000;
            consumer._fetchRound = 0;
            consumer._stuck = {};
            consumer._closed = true; // run _fetch by hand, no timer loop
            consumer.subscriptions = { 'my-topic:0': { topic: 'my-topic', partition: 0, leader: 1, offset: 5 } };
            consumer.client = {
                fetchRequest: sinon.stub().returns(Promise.resolve([
                    { topic: 'my-topic', partition: 0, error: errors.byName('UnknownTopicId') }
                ])),
                warn: sinon.spy(),
                debug: sinon.spy(),
                error: sinon.spy()
            };
            consumer._updateSubscription = sinon.stub().returns(Promise.resolve(null));

            function next() {
                round++;
                return consumer._fetch().then(function () { return round < 6 ? next() : null; });
            }

            return next().then(function () {
                consumer._updateSubscription.callCount.should.equal(6);
                consumer.client.error.callCount.should.equal(0);
                consumer.client.warn.callCount.should.equal(0);
            });
        });

        it('should stay on Fetch v12 after UnknownTopicId even when metadata still returns the ID', function () {
            var topicId = '550e8400-e29b-41d4-a716-446655440000';
            var consumer = Object.create(BaseConsumer.prototype);
            var conn = fakeConnection(16, function (cid, apiVersion) {
                return apiVersion === 16 ? fetchResponseV16(cid, topicId, 100) : fetchResponseV12(cid, 0);
            });

            client.brokerConnections[1] = conn;
            client.topicIds['my-topic'] = topicId;
            client.topicNames[topicId] = 'my-topic';
            // the metadata broker already knows the ID, the partition leader does not (Window 2 rolling restart)
            client.metadataRequest = sinon.stub().returns(Promise.resolve(metadataWith(topicId)));

            consumer.options = { handlerConcurrency: 10, idleTimeout: 1000 };
            consumer.idleTimeout = 1000;
            consumer._fetchRound = 0;
            consumer._stuck = {};
            consumer._closed = true; // run _fetch by hand, no timer loop
            consumer.client = client;
            consumer.subscriptions = { 'my-topic:0': { topic: 'my-topic', partition: 0, leader: 1, offset: 5, maxBytes: 1024 } };
            consumer._subscribePartition = sinon.stub().returns(Promise.resolve());

            return consumer._fetch().then(function () {
                client.metadataRequest.callCount.should.equal(1);
                consumer._subscribePartition.should.have.been.calledWith('my-topic', 0, sinon.match({ offset: 5 }));
                return consumer._fetch();
            }).then(function () {
                conn.sentVersions.should.eql([16, 12]);
            });
        });
    });
});
