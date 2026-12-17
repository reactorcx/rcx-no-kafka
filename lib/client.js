'use strict';

var Connection    = require('./connection');
var Protocol      = require('./protocol');
var errors        = require('./errors');
var utils         = require('./utils');
var Logger        = require('./logger');
var compression   = require('./protocol/misc/compression');
var globals       = require('./protocol/globals');
var url           = require('url');
var fs            = require('fs');
var util          = require('util');
var Kafka         = require('./index');
var promiseUtils  = require('./promise-utils');

// how long a topic ID a broker refused stays out of the cache (fetch by name meanwhile)
var REFUSED_TOPIC_ID_MS = 5 * 60 * 1000;

function Client(options) {
    var self = this, logger;

    // ssl: true is shorthand for "use TLS with default options"; expand it so the
    // defaults and the env cert/key fallbacks in init() have an object to work on
    if (options && options.ssl === true) {
        options.ssl = { enabled: true };
    }

    self.options = utils.defaultsDeep(options || {}, {
        clientId: 'no-kafka-client',
        connectionString: process.env.KAFKA_URL || 'kafka://127.0.0.1:9092',
        ssl: {
            cert: process.env.KAFKA_CLIENT_CERT,
            key: process.env.KAFKA_CLIENT_CERT_KEY,
            // secureProtocol: 'TLSv1_method',
            rejectUnauthorized: true,
            // ciphers: 'DHE-RSA-AES128-SHA256:DHE-RSA-AES128-SHA:DHE-RSA-AES256-SHA256:DHE-RSA-AES256-SHA:AES128-SHA256:AES128-SHA:AES256-SHA256:AES256-SHA:RC4-SHA',
            ca: process.env.KAFKA_CLIENT_CA
        },
        asyncCompression: true,
        brokerRedirection: false,
        rebootstrap: false,
        reconnectionDelay: {
            min: 1000,
            max: 1000
        },
        logger: {
            logLevel: 5,
            logstash: {
                enabled: false
            }
        }
    });
    if (!self.validateId(self.options.clientId)) {
        throw new Error('Invalid clientId. Kafka IDs may not contain the following characters: ?:,"');
    }

    logger = new Logger(self.options.logger);

    // prepend clientId argument
    ['log', 'debug', 'error', 'warn', 'trace'].forEach(function (m) {
        self[m] = logger[m].bind(logger, self.options.clientId);
    });

    self.protocol = new Protocol({
        bufferSize: 256 * 1024
    });

    // client metadata
    self.initialBrokers = []; // based on options.connectionString, used for metadata requests
    self.brokerConnections = {};
    self.topicMetadata = Object.create(null); // null prototype: topic names are data-driven

    self.correlationId = 0;

    // group metadata
    self.groupCoordinators = Object.create(null);

    // broker rack info (nodeId -> rack string)
    self.brokerRacks = {};

    // topic ID cache (KIP-516)
    self.topicIds = Object.create(null);    // topicName -> UUID string
    self.topicNames = Object.create(null);  // UUID string -> topicName
    self.refusedTopicIds = Object.create(null); // topicName -> { topicId, until }: an ID a broker refused, not cached again before until

    // idempotent/transactional state
    self.producerId = -1;
    self.producerEpoch = -1;
    self.transactionCoordinators = Object.create(null);

    // share group coordinators (KIP-932)
    self.shareCoordinators = Object.create(null);

    self._updateMetadata_running = Promise.resolve();
    self._updateMetadata_pending = false;
}

module.exports = Client;

function _mapTopics(topics) {
    var result = [], i, j, k, group, tv, p, item, key;
    for (i = 0; i < topics.length; i++) {
        group = Array.isArray(topics[i]) ? topics[i] : [topics[i]];
        for (j = 0; j < group.length; j++) {
            tv = group[j];
            if (tv === null) { continue; } // requiredAcks=0
            for (k = 0; k < tv.partitions.length; k++) {
                p = tv.partitions[k];
                item = { topic: tv.topicName, partition: p.partition };
                for (key in p) {
                    if (key !== 'partition' && p.hasOwnProperty(key)) {
                        item[key] = p[key];
                    }
                }
                result.push(item);
            }
        }
    }
    return result;
}

Client.prototype.init = function () {
    var self = this, p = Promise.resolve(), readFile = util.promisify(fs.readFile);

    // A file URL, or a string or Buffer without a PEM header, is a file, read here; anything else
    // (PEM text, or tls's arrays and { pem, passphrase } objects) goes to tls as is. Decided per
    // value, by a whole header line (PEM may follow a newline), not "-----BEGIN " anywhere: a path
    // may hold that, even at its start
    function _pemOrFile(value) {
        if (value instanceof url.URL) {
            return readFile(value);
        }
        if ((typeof value !== 'string' && !Buffer.isBuffer(value)) || /^[ \t]*-----BEGIN [^\r\n]*-----[ \t]*\r?$/m.test(value.toString('utf8'))) {
            return Promise.resolve(value);
        }
        return readFile(value);
    }

    // deprecated but backward compatible ssl cert/key options
    if (self.options.ssl.certFile && self.options.ssl.keyFile) {
        self.options.ssl.cert = self.options.ssl.certFile;
        self.options.ssl.key = self.options.ssl.keyFile;
    } else if (self.options.ssl.certStr && self.options.ssl.keyStr) {
        self.options.ssl.cert = self.options.ssl.certStr;
        self.options.ssl.key = self.options.ssl.keyStr;
    } else if (process.env.KAFKA_CLIENT_CERT_STR && process.env.KAFKA_CLIENT_CERT_KEY_STR) {
        self.options.ssl.cert = process.env.KAFKA_CLIENT_CERT_STR;
        self.options.ssl.key = process.env.KAFKA_CLIENT_CERT_KEY_STR;
    }

    if (self.options.ssl.cert && self.options.ssl.key) {
        p = Promise.all([
            _pemOrFile(self.options.ssl.cert),
            _pemOrFile(self.options.ssl.key).catch(function (err) {
                // not err itself: a key that isn't PEM text (base64, DER) is in its message and path
                throw new Error('Failed to read ssl.key as a file (' + err.code + '): give the key as PEM text or a file path');
            })
        ])
        .then(function (r) {
            self.options.ssl.cert = r[0];
            self.options.ssl.key = r[1];
        });
    }

    if (self.options.ssl.ca) {
        // chain after the cert/key reads — overwriting p would drop their promise
        p = p.then(function () {
            return _pemOrFile(self.options.ssl.ca).then(function (ca) {
                self.options.ssl.ca = ca;
            });
        });
    }

    return p.then(function () {
        self.initialBrokers = self.options.connectionString.split(',').map(function (hostStr) {
            var parsed, config;

            parsed = self.parseHostString(hostStr);
            config = self.checkBrokerRedirect(parsed.host, parsed.port);

            return config.host && config.port ? self._createConnection(config.host, config.port) : undefined;
        });

        self.initialBrokers = self.initialBrokers.filter(Boolean);

        if (self.initialBrokers.length === 0) {
            throw new Error('No initial hosts to connect');
        }
    })
    .then(function () {
        // discover API versions for each initial broker before first metadata request
        return Promise.all(self.initialBrokers.map(function (conn) {
            return self.apiVersionsRequest(conn);
        }));
    })
    .then(function () {
        return self.updateMetadata();
    });
};

// Largest response frame accepted when maxFrameSize isn't set: 100MB (the broker's
// socket.request.max.bytes default), or more when the consumer asks for fetch responses
// of maxBytes larger than that — a legitimate reply must never trip the limit
Client.prototype._maxFrameSize = function () {
    var maxBytes = this.options.maxBytes;
    var defaultSize = 100 * 1024 * 1024;
    var headroom = 1024 * 1024; // response and per-partition headers around the records

    if (this.options.maxFrameSize !== undefined) {
        return this.options.maxFrameSize;
    }
    if (typeof maxBytes === 'number' && maxBytes + headroom > defaultSize) {
        return maxBytes + headroom;
    }
    return defaultSize;
};

Client.prototype._createConnection = function (host, port) {
    if (host && port) {
        return new Connection({
            host: host,
            port: port,
            ssl: this.options.ssl,
            connectionTimeout: this.options.connectionTimeout,
            socketTimeout: this.options.socketTimeout,
            requestTimeout: this.options.requestTimeout,
            maxFrameSize: this._maxFrameSize(),
        });
    }

    return undefined;
};

// KIP-899: re-bootstrap when all known brokers are unavailable
Client.prototype._rebootstrap = function () {
    var self = this;

    // close old initialBroker connections
    self.initialBrokers.forEach(function (c) { c.close(); });

    // re-parse connectionString to create fresh connections (DNS re-resolves on connect)
    self.initialBrokers = self.options.connectionString.split(',').map(function (hostStr) {
        var parsed = self.parseHostString(hostStr);
        var config = self.checkBrokerRedirect(parsed.host, parsed.port);
        return config.host && config.port ? self._createConnection(config.host, config.port) : undefined;
    }).filter(Boolean);

    // discover API versions for each new connection
    return Promise.all(self.initialBrokers.map(function (conn) {
        return self.apiVersionsRequest(conn);
    }));
};

Client.prototype.end = function () {
    var self = this;

    self.finished = true;

    return Promise.all(
        Array.prototype.concat(
            self.initialBrokers, Object.values(self.brokerConnections),
            Object.values(self.groupCoordinators), Object.values(self.transactionCoordinators),
            Object.values(self.shareCoordinators))
        .map(function (c) {
            if (c && typeof c.close === 'function') {
                return c.close();
            }
            // a coordinator lookup that has its connection: close it now, not once the lookup resolves
            if (c && c.connection) {
                return c.connection.close();
            }
            // a lookup still finding its coordinator: its connection is closed when it comes, but
            // end() doesn't wait for that (it can take connectionTimeout)
            if (c && typeof c.then === 'function') {
                c.then(function (conn) { return conn.close(); }).catch(function (err) {
                    self.warn('Failed to close connection during shutdown:', err);
                });
            }
            return null;
        }));
};

Client.prototype.parseHostString = function (hostString) {
    var hostStr = hostString.trim(), parsed;

    // Prepend the protocol, if required
    if (!/^([a-z+]+:)?\/\//.test(hostStr)) {
        hostStr = 'kafka://' + hostStr;
    }
    parsed = url.parse(hostStr);

    return {
        host: parsed.hostname,
        port: parsed.port ? parseInt(parsed.port) : 9092
    };
};

Client.prototype.checkBrokerRedirect = function (host, port) {
    var fullName, fullNameProtocol;
    var redirect = this.options.brokerRedirection;

    // No remapper
    if (!redirect) {
        return {
            host: host,
            port: port
        };
    }

    // Use a function
    if (typeof redirect === 'function') {
        return redirect(host, port);
    }

    // Name, without protocol
    fullName = host + ':' + port.toString();
    if (redirect[fullName]) {
        return this.parseHostString(redirect[fullName]);
    }

    // Name, with protocol
    fullNameProtocol = 'kafka://' + host + ':' + port.toString();
    if (redirect[fullNameProtocol]) {
        return this.parseHostString(redirect[fullNameProtocol]);
    }

    return {
        host: host,
        port: port
    };
};

Client.prototype.nextCorrelationId = function () {
    if (this.correlationId === 2147483647) {
        this.correlationId = 0;
    }
    return this.correlationId++;
};

Client.prototype.updateMetadata = function (topicNames) {
    var self = this;
    var runningTopics, uncovered;

    if (self._updateMetadata_pending) {
        // if the in-flight refresh doesn't cover the requested topics, chain a
        // follow-up — otherwise this caller would get back metadata without them
        runningTopics = self._updateMetadata_topics || [];
        uncovered = (topicNames || []).some(function (t) {
            return runningTopics.indexOf(t) === -1;
        });
        if (uncovered) {
            return self._updateMetadata_running.catch(function () { return null; }).then(function () {
                return self.updateMetadata(topicNames);
            });
        }
        return self._updateMetadata_running;
    }

    self._updateMetadata_topics = topicNames;
    self._updateMetadata_pending = true;
    // started inside a promise so a synchronous throw still clears the pending flag below
    self._updateMetadata_running = Promise.resolve().then(function _try() {
        if (self.finished === true) {
            return Promise.resolve(null);
        }

        return self.metadataRequest(topicNames).catch(function (err) {
            // KIP-899: re-bootstrap when all known brokers are unavailable (not once end() has closed
            // them: the new connections would be left open)
            if (self.options.rebootstrap && !self.finished) {
                self.warn('All brokers unavailable, attempting rebootstrap from connectionString');
                return self._rebootstrap().then(function () {
                    return self.metadataRequest(topicNames);
                });
            }
            throw err;
        }).then(function (response) {
            var oldConnections = self.brokerConnections;

            if (self.finished) { // end() ran meanwhile: open no connections from a late response
                return null;
            }
            self.brokerConnections = {};

            response.broker.forEach(function (broker) {
                var remapped = self.checkBrokerRedirect(broker.host, broker.port);
                var connection, oldKeys = Object.keys(oldConnections), ki;
                for (ki = 0; ki < oldKeys.length; ki++) {
                    if (oldConnections[oldKeys[ki]].equal(remapped.host, remapped.port)) {
                        connection = oldConnections[oldKeys[ki]];
                        delete oldConnections[oldKeys[ki]];
                        break;
                    }
                }

                self.brokerConnections[broker.nodeId] = connection || self._createConnection(remapped.host, remapped.port);
                if (broker.rack) {
                    self.brokerRacks[broker.nodeId] = broker.rack;
                }
            });

            Object.values(oldConnections).forEach(function (c) { c.close(); });

            response.topicMetadata.forEach(function (topic) {
                var refused;

                // e.g. still being created, deleted, or not authorized: an empty entry would read as
                // "zero partitions"; left out, lookups refresh and then report UnknownTopicOrPartition
                if (topic.error) {
                    self.warn('Metadata for topic', topic.topicName, 'returned', topic.error.code || topic.error);
                    delete self.topicMetadata[topic.topicName];
                    return;
                }
                self.topicMetadata[topic.topicName] = {};
                topic.partitionMetadata.forEach(function (partition) {
                    self.topicMetadata[topic.topicName][partition.partitionId] = partition;
                });
                // KIP-516: cache topic IDs from metadata v10+ responses. The latest reply wins, as in Java's
                // Metadata: nothing in metadata orders two IDs (a lagging broker may still report a recreated
                // topic's old one), and ListOffsets carries none. A consumer keeps its position across a
                // recreation, as Java's does (see README, Known limitations)
                refused = self.refusedTopicIds[topic.topicName];
                if (topic.topicId && refused && refused.topicId === topic.topicId && refused.until > Date.now()) {
                    // a broker refused this ID lately; keep using names, or fetch is refused again on every refresh
                    self.debug('Not caching topic ID', topic.topicId, 'for', topic.topicName, '(refused by a broker)');
                } else if (topic.topicId) {
                    delete self.refusedTopicIds[topic.topicName];
                    self.topicIds[topic.topicName] = topic.topicId;
                    self.topicNames[topic.topicId] = topic.topicName;
                } else {
                    // no ID now (old metadata version, or IBP < 2.8 again) - forget a cached one so fetch falls back to names
                    self._forgetTopicId(topic.topicName);
                }
            });

            if (Object.keys(self.brokerConnections).length === 0) {
                self.warn('No broker metadata received, retrying metadata request in 1000ms');
                return promiseUtils.delay(1000).then(_try);
            }

            // discover API versions for each new broker connection
            return Promise.all(Object.values(self.brokerConnections).map(function (conn) {
                if (conn.apiVersions === null) {
                    return self.apiVersionsRequest(conn);
                }
                return null;
            })).then(function () { return null; });
        });
    })
    .then(function (val) {
        self._updateMetadata_pending = false;
        return val;
    }, function (err) {
        self._updateMetadata_pending = false;
        throw err;
    });

    return self._updateMetadata_running;
};

Client.prototype._waitMetadata = function () {
    var self = this;

    // the refresh's own caller handles its failure; requests waiting on it run on the
    // metadata they have
    if (self._updateMetadata_pending) {
        return self._updateMetadata_running.catch(function () { return null; });
    }

    return Promise.resolve();
};

// initial (bootstrap) brokers plus any live broker connections, one per address —
// a long-running client must survive its bootstrap brokers being decommissioned
Client.prototype._anyBrokerCandidates = function () {
    var seen = {}, candidates = [];

    this.initialBrokers.concat(Object.values(this.brokerConnections)).forEach(function (c) {
        var key = c.server();
        if (!seen[key]) {
            seen[key] = true;
            candidates.push(c);
        }
    });
    return candidates;
};

// _sendToAnyBroker sends the same bytes to every candidate, so pick the highest version all of them
// support: mid rolling upgrade an older broker closes the connection on a version it doesn't know.
// 0 when no candidate has reported its versions yet
Client.prototype._anyBrokerVersion = function (apiKey) {
    var max = null;

    // every connection _sendToAnyBroker may use (a duplicate address doesn't change the minimum)
    this.initialBrokers.concat(Object.values(this.brokerConnections)).forEach(function (c) {
        if (c.apiVersions && c.apiVersions[apiKey]) {
            max = max === null ? c.apiVersions[apiKey].max : Math.min(max, c.apiVersions[apiKey].max);
        }
    });
    return max === null ? 0 : max;
};

Client.prototype._sendToAnyBroker = function (correlationId, buffer, parseResponse) {
    var self = this;
    var settled = false;
    var errorsList = [];
    var candidates = self._anyBrokerCandidates();
    var total = candidates.length;

    if (total === 0) {
        return Promise.reject(new errors.NoKafkaConnectionError('all', 'No brokers available'));
    }

    return new Promise(function (resolve, reject) {
        candidates.forEach(function (connection) {
            connection.send(correlationId, buffer).then(function (responseBuffer) {
                return parseResponse(responseBuffer);
            }).then(function (result) {
                if (!settled) {
                    settled = true;
                    candidates.forEach(function (c) {
                        c.cancelPending(correlationId);
                    });
                    resolve(result);
                }
            }, function (err) {
                if (settled) { return; } // already resolved — ignore secondary rejections
                errorsList.push(err);
                if (errorsList.length === total) {
                    candidates.forEach(function (c) {
                        c.cancelPending(correlationId);
                    });
                    reject(errorsList[0]);
                }
            });
        });
    });
};

Client.prototype.metadataRequest = function (topicNames) {
    var self = this, correlationId = self.nextCorrelationId();
    var metadataMax = 0;
    var buffer, responseName;

    // sent to every broker at once: the highest version all of them support
    metadataMax = self._anyBrokerVersion(globals.API_KEYS.MetadataRequest);
    if (metadataMax >= 13) {
        buffer = self.protocol.write().MetadataRequestV13({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: (topicNames || []).map(function (name) {
                return { topicId: null, name: name }; // by name, as Java does: an ID goes stale when the topic is recreated
            })
        }).result;
        responseName = 'MetadataResponseV13';
    } else if (metadataMax >= 12) {
        buffer = self.protocol.write().MetadataRequestV12({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: (topicNames || []).map(function (name) {
                return { topicId: null, name: name }; // by name, as Java does: an ID goes stale when the topic is recreated
            })
        }).result;
        responseName = 'MetadataResponseV12';
    } else if (metadataMax >= 11) {
        buffer = self.protocol.write().MetadataRequestV11({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: (topicNames || []).map(function (name) {
                return { topicId: null, name: name };
            })
        }).result;
        responseName = 'MetadataResponseV11';
    } else if (metadataMax >= 10) {
        buffer = self.protocol.write().MetadataRequestV10({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: (topicNames || []).map(function (name) {
                return { topicId: null, name: name };
            })
        }).result;
        responseName = 'MetadataResponseV10';
    } else if (metadataMax >= 9) {
        buffer = self.protocol.write().MetadataRequestV9({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: topicNames || []
        }).result;
        responseName = 'MetadataResponseV9';
    } else if (metadataMax >= 8) {
        buffer = self.protocol.write().MetadataRequestV8({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: topicNames || []
        }).result;
        responseName = 'MetadataResponseV8';
    } else if (metadataMax >= 7) {
        buffer = self.protocol.write().MetadataRequestV7({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: topicNames || []
        }).result;
        responseName = 'MetadataResponseV7';
    } else if (metadataMax >= 5) {
        buffer = self.protocol.write().MetadataRequestV5({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: topicNames || []
        }).result;
        responseName = 'MetadataResponseV5';
    } else if (metadataMax >= 1) {
        buffer = self.protocol.write().MetadataRequestV1({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: topicNames || []
        }).result;
        responseName = 'MetadataResponseV1';
    } else {
        buffer = self.protocol.write().MetadataRequest({
            correlationId: correlationId,
            clientId: self.options.clientId,
            topicNames: topicNames || []
        }).result;
        responseName = 'MetadataResponse';
    }

    return self._sendToAnyBroker(correlationId, buffer, function (responseBuffer) {
        var result = self.protocol.read(responseBuffer)[responseName]().result;
        // v13+: an error for the whole response (e.g. RebootstrapRequired). Rejected here, before
        // updateMetadata replaces the brokers; requests waiting on the refresh go on (_waitMetadata)
        if (result.error) {
            throw result.error;
        }
        if (result.controllerId !== undefined) {
            self.controllerId = result.controllerId;
        }
        if (result.clusterId !== undefined) {
            self.clusterId = result.clusterId;
        }
        return result;
    });
};

Client.prototype.getTopicPartitions = function (topic) {
    var self = this;

    function _try() {
        if (Object.prototype.hasOwnProperty.call(self.topicMetadata, topic)) {
            return self.topicMetadata[topic];
        }
        throw errors.byName('UnknownTopicOrPartition');
    }

    return self._waitMetadata().then(_try)
    .catch(function (err) {
        if (err && err.code === 'UnknownTopicOrPartition') {
            return self.updateMetadata([topic]).then(_try);
        }
        throw err;
    })
    .then(function (obj) { return Object.values(obj); });
};

Client.prototype.findLeader = function (topic, partition) {
    var self = this;

    function _try() {
        var tm = self.topicMetadata[topic], r = -1;
        if (!tm || !tm[partition]) {
            throw errors.byName('UnknownTopicOrPartition');
        }
        if (tm[partition].leader !== undefined) {
            r = tm[partition].leader;
        }
        // a known partition with leader -1 is mid-election: retriable, not unknown
        if (r === -1) {
            throw errors.byName('LeaderNotAvailable');
        }
        if (!self.brokerConnections[r]) {
            throw errors.byName('LeaderNotAvailable');
        }
        return r;
    }

    return self._waitMetadata().then(_try)
    .catch(function (err) {
        if (err && (err.code === 'UnknownTopicOrPartition' || err.code === 'LeaderNotAvailable')) {
            return self.updateMetadata([topic]).then(_try);
        }
        throw err;
    });
};

Client.prototype.leaderServer = function (leader) {
    var conn = this.brokerConnections[leader];
    return conn && typeof conn.server === 'function' ? conn.server() : '-';
};

// the cached coordinator may have moved or its connection is gone: the caller drops it
// (closing its socket) so the next request looks the coordinator up again. A timed-out request
// counts as a lost connection, as in Java's NetworkClient (which disconnects the node)
function _coordinatorLost(err) {
    return err instanceof errors.NoKafkaConnectionError
        || (err && (err.code === 'NotCoordinatorForGroup' || err.code === 'GroupCoordinatorNotAvailable'));
}

// .catch() for a request sent to `connection`, a coordinator from cache[key]: drops it when it is lost
Client.prototype._coordinatorCatch = function (update, key, connection) {
    var self = this;
    return function (err) {
        if (_coordinatorLost(err)) {
            update.call(self, key, connection);
        }
        throw err;
    };
};

// the acks still meant for topicId: one tagged with another ID is for a topic since deleted and
// recreated under the same name, and must not be applied to the new one's records
function _acksForTopic(batches, topicId) {
    return (batches || []).filter(function (b) { return b.topicId === undefined || b.topicId === topicId; });
}

function _legacyCrcError() {
    return new Error('Corrupt legacy message (CRC32 or length mismatch)');
}

function _fakeTopicsErrorResponse(topics, error) {
    return topics.map(function (t) {
        return {
            topicName: t.topicName,
            partitions: t.partitions.map(function (p) {
                return {
                    partition: p.partition,
                    error: error
                };
            })
        };
    });
}

// a ShareFetch the broker didn't take (not sent, rejected as a whole, or lost in transit): its
// partitions' errors, marked so the session epoch isn't advanced as for a fetch the broker took
function _notFetched(topics, error) {
    return _fakeTopicsErrorResponse(topics, error).map(function (t) { return Object.assign(t, { notFetched: true }); });
}

// Legacy (MessageSet) fetched messages, decompressed one by one (an Error where that
// failed). Deliver only those before the first failure: delivering later ones would move
// the consumer's offset past it. If the first one fails, it is the partition error.
// RecordBatch fetches do the same in _decompressRecordBatches.
function _untilFailure(decoded, fetchOffset) {
    var messages = [], i, group, j;
    for (i = 0; i < decoded.length; i++) {
        if (decoded[i] instanceof Error) {
            if (!messages.length) { return { messageSet: [], error: decoded[i] }; }
            break;
        }
        // A compressed wrapper can start before the requested position.
        group = Array.isArray(decoded[i]) ? decoded[i] : [decoded[i]];
        for (j = 0; j < group.length; j++) {
            if (!(group[j].offset < fetchOffset)) { messages.push(group[j]); }
        }
    }
    return { messageSet: messages };
}

// the parts of ranges ({firstOffset, lastOffset, ...}) that lie inside `keep`, in one
// sweep over both sorted lists. Offsets already covered by an earlier range are dropped,
// which keeps the output linear even if a broker sends overlapping ranges
function _withinRanges(ranges, keep) {
    var out = [], merged = [], j = 0, done = -Infinity;
    function byFirst(a, b) { return a.firstOffset - b.firstOffset; }

    keep.slice().sort(byFirst).forEach(function (k) {
        var last = merged[merged.length - 1];
        if (last && k.firstOffset <= last.lastOffset + 1) {
            last.lastOffset = Math.max(last.lastOffset, k.lastOffset);
        } else {
            merged.push({ firstOffset: k.firstOffset, lastOffset: k.lastOffset });
        }
    });

    ranges.slice().sort(byFirst).forEach(function (r) {
        var from = Math.max(r.firstOffset, done + 1), k;
        if (from > r.lastOffset) { return; }
        done = r.lastOffset;
        while (j < merged.length && merged[j].lastOffset < from) { j++; }
        for (k = j; k < merged.length && merged[k].firstOffset <= r.lastOffset; k++) {
            out.push(Object.assign({}, r, {
                firstOffset: Math.max(from, merged[k].firstOffset),
                lastOffset: Math.min(r.lastOffset, merged[k].lastOffset)
            }));
        }
    });
    return out;
}

// the records (ascending offsets) inside ranges (sorted, not overlapping: _withinRanges output)
function _recordsInRanges(records, ranges) {
    var j = 0;
    return records.filter(function (m) {
        while (j < ranges.length && ranges[j].lastOffset < m.offset) { j++; }
        return j < ranges.length && ranges[j].firstOffset <= m.offset;
    });
}

// whether a decoded batch holds a record outside its header's offset span
function _outsideBatch(records, header) {
    return records.some(function (m) {
        return !(m.offset >= header.baseOffset && m.offset <= header.baseOffset + header.lastOffsetDelta);
    });
}

Client.prototype.produceRequest = function (requests, codec, compressionLevel) {
    var self = this, compressionPromises = [];

    var compress = self.options.asyncCompression ? compression.compressAsync : compression.compress;

    function processPartition(pv, pk, leader) {
        var conn = self.brokerConnections[leader];
        var produceVersion = conn ? self._negotiateVersion(conn, globals.API_KEYS.ProduceRequest, 13) : 0;
        var partition = parseInt(pk);
        var _r, recordsList, now, firstTs, maxTs, j, recTs, tmpWriter, recordsBuf;

        if (produceVersion >= 3) {
            // RecordBatch v2 format
            now = Date.now();
            recordsList = pv.map(function (mv) {
                var ts = mv.message.timestamp;
                return {
                    key: mv.message.key,
                    value: mv.message.value,
                    timestamp: ts === undefined || ts === null ? now : ts,
                    headers: mv.message.headers
                };
            });

            firstTs = recordsList[0].timestamp;
            _r = {
                partition: partition,
                batch: {
                    baseOffset: 0,
                    timestamp: firstTs,
                    records: recordsList,
                    codec: codec
                }
            };

            if (self.producerId >= 0) {
                _r.batch.producerId = self.producerId;
                _r.batch.producerEpoch = self.producerEpoch;
                _r.batch.baseSequence = pv[0]._baseSequence !== null && pv[0]._baseSequence !== undefined ? pv[0]._baseSequence : -1;
                if (self.options.transactionalId) {
                    _r.batch.isTransactional = true;
                }
            }

            if (codec > 0) {
                // serialize records to a buffer, then compress
                maxTs = firstTs;
                tmpWriter = self.protocol.write();
                for (j = 0; j < recordsList.length; j++) {
                    recTs = recordsList[j].timestamp;
                    if (recTs > maxTs) { maxTs = recTs; }
                    tmpWriter.Record({
                        attributes: 0,
                        timestampDelta: recTs - firstTs,
                        offsetDelta: j,
                        key: recordsList[j].key,
                        value: recordsList[j].value,
                        headers: recordsList[j].headers || []
                    });
                }
                recordsBuf = Buffer.from(tmpWriter.result);

                compressionPromises.push(compress(recordsBuf, codec, compressionLevel).then(function (compressed) {
                    _r.batch.compressedRecords = compressed;
                    _r.batch.firstTimestamp = firstTs;
                    _r.batch.maxTimestamp = maxTs;
                    _r.batch.recordCount = recordsList.length;
                    _r.batch.lastOffsetDelta = recordsList.length > 0 ? recordsList.length - 1 : 0;
                    _r.batch.records = [];
                })
                .catch(function (err) {
                    self.warn('Failed to compress RecordBatch', err);
                    _r.batch.codec = 0; // fall back to uncompressed
                }));
            }

            return _r;
        }

        // legacy MessageSet format
        _r = {
            partition: partition,
            messageSet: []
        };
        compressionPromises.push(self._compressMessageSet(pv.map(function (mv) {
            return { offset: 0, message: mv.message };
        }), codec, compressionLevel).then(function (messageSet) {
            _r.messageSet = messageSet;
        }));
        return _r;
    }

    return self._waitMetadata().then(function () {
        var leaderGroups = utils.groupBy(requests, function (r) { return r.leader; });
        requests = {};
        Object.keys(leaderGroups).forEach(function (leader) {
            var topicGroups = utils.groupBy(leaderGroups[leader], function (r) { return r.topic; });
            requests[leader] = Object.keys(topicGroups).map(function (t) {
                var partGroups = utils.groupBy(topicGroups[t], function (r) { return r.partition; });
                return {
                    topicName: t,
                    // stamped sequences belong to the topic ID they were stamped for (_topicId): a refresh
                    // during compression may learn a recreated topic's ID, which they must not go to
                    topicId: topicGroups[t][0]._topicId,
                    _requests: topicGroups[t],
                    partitions: Object.keys(partGroups).map(function (pk) {
                        return processPartition(partGroups[pk], pk, leader);
                    })
                };
            });
        });

        return Promise.all(compressionPromises).then(function () {
            var jobs = [];
            // Produce v13 names topics by ID only. Topics without a known ID go in a request of their own,
            // by name (v12, below), so the others keep v13's check that their ID is still the topic's
            Object.keys(requests).forEach(function (leader) {
                var topics = requests[leader], conn = self.brokerConnections[leader];
                var hasId = function (t) { return !!(t.topicId || self.topicIds[t.topicName]); };
                var withId = topics.filter(hasId);
                if (conn && self._negotiateVersion(conn, globals.API_KEYS.ProduceRequest, 13) >= 13
                        && withId.length > 0 && withId.length < topics.length) {
                    jobs.push({ leader: leader, topics: withId });
                    jobs.push({ leader: leader, topics: topics.filter(function (t) { return !hasId(t); }) });
                } else {
                    jobs.push({ leader: leader, topics: topics });
                }
            });
            return Promise.all(jobs.map(function (job) {
                var leader = job.leader, topics = job.topics;
                var correlationId = self.nextCorrelationId();
                var conn = self.brokerConnections[leader];
                var produceVersion = conn ? self._negotiateVersion(conn, globals.API_KEYS.ProduceRequest, 13) : 0;
                var buffer, responseName, stale = [];

                // a request of topics without a known ID (metadata from before v10): by v13 they would go
                // out as the zero UUID and the reply couldn't be matched. By name instead
                if (produceVersion >= 13 && topics.some(function (t) { return !(t.topicId || self.topicIds[t.topicName]); })) {
                    produceVersion = 12;
                }

                // stamped sequences whose topic was recreated while they compressed (a refresh learned a
                // new ID): sent by name (Produce < v13) they would land in the new log. Not sent
                topics = topics.filter(function (t) {
                    var current = self.topicIds[t.topicName];
                    if (t.topicId !== undefined && current !== undefined && current !== t.topicId) {
                        stale.push(t);
                        return false;
                    }
                    return true;
                });
                stale = _fakeTopicsErrorResponse(stale, errors.byName('UnknownTopicId'));
                if (topics.length === 0) {
                    return stale;
                }
                // stamped sequences not yet tied to an ID are tied to the one known as they go out, so a
                // retry after the topic is recreated is caught (Producer._send's recreated check)
                topics.forEach(function (t) {
                    var current = self.topicIds[t.topicName];
                    if (t.topicId === undefined && current !== undefined) {
                        t._requests.forEach(function (r) {
                            if (r._baseSequence !== undefined && r._topicId === undefined) {
                                r._topicId = current;
                            }
                        });
                    }
                });
                function _withStale(r) {
                    return stale.length > 0 ? (r || []).concat(stale) : r;
                }

                // a concurrent metadata refresh may have removed this leader
                if (!conn) {
                    return _fakeTopicsErrorResponse(topics, errors.byName('LeaderNotAvailable')).concat(stale);
                }
                // idempotent/transactional records need RecordBatch (Produce v3+); never
                // silently fall back to the legacy format, which drops the producerId.
                // Unknown versions (apiVersions null) are rediscovered by the retry's
                // metadata refresh; a broker that answered without v3 can't do it at all
                if (self.producerId >= 0 && produceVersion < 3) {
                    return _fakeTopicsErrorResponse(topics, errors.byName(conn.apiVersions === null ? 'LeaderNotAvailable' : 'UnsupportedForMessageFormat')).concat(stale);
                }

                if (produceVersion >= 13) {
                    buffer = self.protocol.write().ProduceRequestV13({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics.map(function (t) {
                            return { topicId: t.topicId || self.topicIds[t.topicName] || null, partitions: t.partitions };
                        })
                    }).result;
                    responseName = 'ProduceResponseV13';
                } else if (produceVersion >= 12) {
                    buffer = self.protocol.write().ProduceRequestV12({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponseV10'; // v12 response same as v10
                } else if (produceVersion >= 11) {
                    buffer = self.protocol.write().ProduceRequestV11({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponseV10'; // v11 response same wire format as v10
                } else if (produceVersion >= 10) {
                    buffer = self.protocol.write().ProduceRequestV10({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponseV10';
                } else if (produceVersion >= 9) {
                    buffer = self.protocol.write().ProduceRequestV9({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponseV9';
                } else if (produceVersion >= 8) {
                    buffer = self.protocol.write().ProduceRequestV8({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponseV7'; // v8 response same wire format as v7
                } else if (produceVersion >= 7) {
                    buffer = self.protocol.write().ProduceRequestV7({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponseV5'; // v7 response same wire format as v5
                } else if (produceVersion >= 5) {
                    buffer = self.protocol.write().ProduceRequestV5({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponseV5';
                } else if (produceVersion >= 3) {
                    buffer = self.protocol.write().ProduceRequestV3({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        transactionalId: self.options.transactionalId || null,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponseV2';
                } else {
                    buffer = self.protocol.write().ProduceRequest({
                        correlationId: correlationId,
                        clientId: self.options.clientId,
                        requiredAcks: self.options.requiredAcks,
                        timeout: self.options.timeout,
                        topics: topics
                    }).result;
                    responseName = 'ProduceResponse';
                }

                return conn.send(correlationId, buffer, self.options.requiredAcks === 0).then(function (responseBuffer) {
                    var result;
                    if (self.options.requiredAcks !== 0) {
                        result = self.protocol.read(responseBuffer)[responseName]().result;
                        // v13 returns topicId instead of topicName — resolve from cache
                        if (produceVersion >= 13) {
                            result.topics.forEach(function (t) {
                                t.topicName = self.topicNames[t.topicId] || t.topicId;
                            });
                        }
                        if (produceVersion >= 10) {
                            self._applyLeaderHints(result.topics, result.nodeEndpoints);
                        }
                        return result.topics;
                    }
                    return null;
                })
                .catch(function (err) {
                    if (err instanceof errors.NoKafkaConnectionError) {
                        return _fakeTopicsErrorResponse(topics, err);
                    }
                    throw err;
                })
                .then(_withStale);
            }));
        })
        .then(_mapTopics);
    });
};

Client.prototype.fetchRequest = function (requests) {
    var self = this, fetchOffsets = {};

    // snapshot the requested offsets: callers' partition objects may change while in flight
    Object.keys(requests).forEach(function (leader) {
        requests[leader].forEach(function (t) {
            t.partitions.forEach(function (p) { fetchOffsets[t.topicName + ':' + p.partition] = p.offset; });
        });
    });

    return self._waitMetadata().then(function () {
        return Promise.all(Object.keys(requests).map(function (leader) {
            var topics = requests[leader];
            var buffer, correlationId = self.nextCorrelationId(), conn, fetchVersion, responseName, requestTopicNames = Object.create(null);
            // fake LeaderNotAvailable for all topics with no leader
            if (leader === '-1' || !self.brokerConnections[leader]) {
                return _fakeTopicsErrorResponse(topics, errors.byName('LeaderNotAvailable'));
            }

            conn = self.brokerConnections[leader];
            fetchVersion = self._negotiateVersion(conn, globals.API_KEYS.FetchRequest, 16);
            fetchVersion = self._capVersionForTopicIds(fetchVersion, 13, topics);
            // remember which ID this request sent for each topic, so the response maps back even if the cache changes
            if (fetchVersion >= 13) {
                topics.forEach(function (t) { requestTopicNames[self.topicIds[t.topicName]] = t.topicName; });
            }

            if (fetchVersion >= 16) {
                // KIP-951: response adds NodeEndpoints
                buffer = self.protocol.write().FetchRequestV16({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    sessionId: 0,
                    sessionEpoch: -1,
                    topics: topics.map(function (t) {
                        return {
                            topicId: self.topicIds[t.topicName] || null,
                            partitions: t.partitions
                        };
                    }),
                    forgottenTopicsData: [],
                    rackId: self.options.rackId || ''
                }).result;
                responseName = 'FetchResponseV16';
            } else if (fetchVersion >= 15) {
                // KIP-903: removes replicaId from request
                buffer = self.protocol.write().FetchRequestV15({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    sessionId: 0,
                    sessionEpoch: -1,
                    topics: topics.map(function (t) {
                        return {
                            topicId: self.topicIds[t.topicName] || null,
                            partitions: t.partitions
                        };
                    }),
                    forgottenTopicsData: [],
                    rackId: self.options.rackId || ''
                }).result;
                responseName = 'FetchResponseV13';
            } else if (fetchVersion >= 14) {
                // KIP-405: tiered storage version bump
                buffer = self.protocol.write().FetchRequestV14({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    sessionId: 0,
                    sessionEpoch: -1,
                    topics: topics.map(function (t) {
                        return {
                            topicId: self.topicIds[t.topicName] || null,
                            partitions: t.partitions
                        };
                    }),
                    forgottenTopicsData: [],
                    rackId: self.options.rackId || ''
                }).result;
                responseName = 'FetchResponseV13';
            } else if (fetchVersion >= 13) {
                // KIP-516: use topicId instead of topic name
                buffer = self.protocol.write().FetchRequestV13({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    sessionId: 0,
                    sessionEpoch: -1,
                    topics: topics.map(function (t) {
                        return {
                            topicId: self.topicIds[t.topicName] || null,
                            partitions: t.partitions
                        };
                    }),
                    forgottenTopicsData: [],
                    rackId: self.options.rackId || ''
                }).result;
                responseName = 'FetchResponseV13';
            } else if (fetchVersion >= 12) {
                buffer = self.protocol.write().FetchRequestV12({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    sessionId: 0,
                    sessionEpoch: -1,
                    topics: topics,
                    forgottenTopicsData: [],
                    rackId: self.options.rackId || ''
                }).result;
                responseName = 'FetchResponseV12';
            } else if (fetchVersion >= 11) {
                buffer = self.protocol.write().FetchRequestV11({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    sessionId: 0,
                    sessionEpoch: -1,
                    topics: topics,
                    forgottenTopicsData: [],
                    rackId: self.options.rackId || ''
                }).result;
                responseName = 'FetchResponseV11';
            } else if (fetchVersion >= 10) {
                buffer = self.protocol.write().FetchRequestV10({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    sessionId: 0,
                    sessionEpoch: -1,
                    topics: topics,
                    forgottenTopicsData: []
                }).result;
                responseName = 'FetchResponseV7';
            } else if (fetchVersion >= 7) {
                buffer = self.protocol.write().FetchRequestV7({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    sessionId: 0,
                    sessionEpoch: -1,
                    topics: topics,
                    forgottenTopicsData: []
                }).result;
                responseName = 'FetchResponseV7';
            } else if (fetchVersion >= 5) {
                buffer = self.protocol.write().FetchRequestV6({
                    apiVersion: fetchVersion,
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'FetchResponseV5';
            } else if (fetchVersion >= 4) {
                buffer = self.protocol.write().FetchRequestV4({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'FetchResponseV4';
            } else if (fetchVersion >= 3) {
                buffer = self.protocol.write().FetchRequestV3({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    maxBytes: self.options.maxBytes || 0x7fffffff,
                    topics: topics
                }).result;
                responseName = 'FetchResponseV3';
            } else {
                buffer = self.protocol.write().FetchRequest({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    maxWaitTime: self.options.maxWaitTime,
                    minBytes: self.options.minBytes,
                    topics: topics
                }).result;
                responseName = 'FetchResponse';
            }

            return conn.send(correlationId, buffer).then(function (responseBuffer) {
                var parsed = self.protocol.read(responseBuffer)[responseName]().result;
                var result = parsed.topics;
                // top-level error = the broker refused the whole request; hand it to every partition so the
                // consumer logs it, refreshes metadata and re-subscribes instead of silently polling forever
                if (parsed.error) {
                    self.warn('Fetch v' + fetchVersion + ' to broker ' + leader + ' refused:', parsed.error.toString());
                    // refused for a topic ID: forget the IDs this request sent, or every retry repeats them
                    if (/^(UnknownTopicId|InconsistentTopicId)$/.test(parsed.error.code)) {
                        Object.keys(requestTopicNames).forEach(function (id) {
                            self._forgetTopicId(requestTopicNames[id], true, id);
                        });
                    }
                    return _fakeTopicsErrorResponse(topics, parsed.error);
                }
                // KIP-516: resolve topicId back to topicName for v13+ responses
                if (fetchVersion >= 13) {
                    result = result.filter(function (t) {
                        t.topicName = requestTopicNames[t.topicId] || self.topicNames[t.topicId] || null;
                        if (!t.topicName) {
                            self.warn('Fetch v' + fetchVersion + ' response from broker ' + leader +
                                ' has unknown topic ID ' + t.topicId + ', its partitions are ignored');
                            return false;
                        }
                        // the broker does not know our cached ID: forget it so the next fetch uses topic names
                        t.partitions.forEach(function (p) {
                            if (p.error && /^(UnknownTopicId|InconsistentTopicId)$/.test(p.error.code)) {
                                self._forgetTopicId(t.topicName, true, t.topicId);
                            }
                        });
                        return true;
                    });
                }
                // KIP-951: apply leader hints from v12+ responses
                if (fetchVersion >= 12) {
                    self._applyLeaderHints(result, parsed.nodeEndpoints || null);
                }
                return result;
            })
            .catch(function (err) {
                if (err instanceof errors.NoKafkaConnectionError) {
                    return _fakeTopicsErrorResponse(topics, err);
                }
                throw err;
            });
        }))
        .then(function (topics) {
            return Promise.all(_mapTopics(topics).map(function (r) {
                var messageSet = r.messageSet || [], corrupt, offset = fetchOffsets[r.topic + ':' + r.partition];

                // check if messageSet contains RecordBatch entries (from v4 response)
                if (messageSet.length > 0 && messageSet[0].header && messageSet[0].recordsRaw) {
                    return self._decompressRecordBatches(messageSet, offset, r.abortedTransactions)
                    .then(function (converted) {
                        return Object.assign({}, r, converted);
                    });
                }

                return Promise.all(messageSet.map(function (m) {
                    if (m.message.crcError) { // corrupt: a failure, as a RecordBatch CRC mismatch is; one Error
                        corrupt = corrupt || _legacyCrcError();
                        return corrupt;
                    }
                    if (m.message.attributes.codec === 0) {
                        return Promise.resolve(m);
                    }

                    return self._decompressMessageSet(m.message, m.offset).catch(function (err) {
                        // reported as the partition error once fetching reaches it
                        return err instanceof Error ? err : new Error(String(err));
                    });
                }))
                .then(function (decoded) {
                    return Object.assign({}, r, _untilFailure(decoded, offset));
                });
            }));
        });
    });
};

Client.prototype.getPartitionOffset = function (leader, topic, partition, time) {
    var self = this;
    var request = {};
    var conn = self.brokerConnections[leader];
    var offsetVersion = conn ? self._negotiateVersion(conn, globals.API_KEYS.OffsetRequest, 6) : 0;

    request[leader] = [{
        topicName: topic,
        partitions: [{
            partition: partition,
            time: time === undefined || time === null ? Kafka.LATEST_OFFSET : time,
            maxNumberOfOffsets: 1
        }]
    }];

    return this.offsetRequest(request).then(function (result) {
        var p = result[0];
        if (p.error) {
            throw p.error;
        }
        // v1 returns single offset, v0 returns offset array
        if (offsetVersion >= 1) {
            return p.offset;
        }
        return p.offset[0];
    });
};

Client.prototype.offsetRequest = function (requests) {
    var self = this;

    return self._waitMetadata().then(function () {
        return Promise.all(Object.keys(requests).map(function (leader) {
            var topics = requests[leader];
            var correlationId = self.nextCorrelationId();
            var conn = self.brokerConnections[leader];
            var offsetVersion = conn ? self._negotiateVersion(conn, globals.API_KEYS.OffsetRequest, 10) : 0;
            var buffer, responseName;

            if (!conn) {
                return _fakeTopicsErrorResponse(topics, errors.byName('LeaderNotAvailable'));
            }

            if (offsetVersion >= 10) {
                buffer = self.protocol.write().OffsetRequestV10({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics,
                    timeoutMs: 0
                }).result;
                responseName = 'OffsetResponseV6'; // v10 response same as v6
            } else if (offsetVersion >= 9) {
                buffer = self.protocol.write().OffsetRequestV9({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'OffsetResponseV6';
            } else if (offsetVersion >= 8) {
                buffer = self.protocol.write().OffsetRequestV8({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'OffsetResponseV6';
            } else if (offsetVersion >= 7) {
                buffer = self.protocol.write().OffsetRequestV7({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'OffsetResponseV6';
            } else if (offsetVersion >= 6) {
                buffer = self.protocol.write().OffsetRequestV6({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'OffsetResponseV6';
            } else if (offsetVersion >= 5) {
                buffer = self.protocol.write().OffsetRequestV5({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'OffsetResponseV4'; // v5 response same as v4
            } else if (offsetVersion >= 4) {
                buffer = self.protocol.write().OffsetRequestV4({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'OffsetResponseV4';
            } else if (offsetVersion >= 2) {
                buffer = self.protocol.write().OffsetRequestV2({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    isolationLevel: self.options.isolationLevel || 0,
                    topics: topics
                }).result;
                responseName = 'OffsetResponseV2'; // v2 response adds throttleTime
            } else if (offsetVersion >= 1) {
                buffer = self.protocol.write().OffsetRequestV1({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    topics: topics
                }).result;
                responseName = 'OffsetResponseV1';
            } else {
                buffer = self.protocol.write().OffsetRequest({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    topics: topics
                }).result;
                responseName = 'OffsetResponse';
            }

            return conn.send(correlationId, buffer).then(function (responseBuffer) {
                return self.protocol.read(responseBuffer)[responseName]().result.topics;
            });
        }))
        .then(_mapTopics);
    });
};

Client.prototype.offsetCommitRequestV0 = function (groupId, requests) {
    var self = this;

    return self._waitMetadata().then(function () {
        return Promise.all(Object.keys(requests).map(function (leader) {
            var topics = requests[leader];
            var correlationId = self.nextCorrelationId();
            var buffer;

            if (!self.brokerConnections[leader]) {
                return _fakeTopicsErrorResponse(topics, errors.byName('LeaderNotAvailable'));
            }

            buffer = self.protocol.write().OffsetCommitRequestV0({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                topics: topics
            }).result;

            return self.brokerConnections[leader].send(correlationId, buffer).then(function (responseBuffer) {
                return self.protocol.read(responseBuffer).OffsetCommitResponse().result.topics;
            });
        }))
        .then(_mapTopics);
    });
};


Client.prototype.offsetFetchRequestV0 = function (groupId, requests) {
    var self = this;

    return self._waitMetadata().then(function () {
        return Promise.all(Object.keys(requests).map(function (leader) {
            var topics = requests[leader];
            var correlationId = self.nextCorrelationId();
            var buffer;

            if (!self.brokerConnections[leader]) {
                return _fakeTopicsErrorResponse(topics, errors.byName('LeaderNotAvailable'));
            }

            buffer = self.protocol.write().OffsetFetchRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                apiVersion: 0,
                groupId: groupId,
                topics: topics
            }).result;

            return self.brokerConnections[leader].send(correlationId, buffer).then(function (responseBuffer) {
                return self.protocol.read(responseBuffer).OffsetFetchResponse().result.topics;
            });
        }))
        .then(_mapTopics);
    });
};

Client.prototype.offsetFetchRequestV1 = function (groupId, requests) {
    var self = this;

    return self._waitMetadata().then(function () {
        return self._findGroupCoordinator(groupId).then(function (connection) {
            var correlationId = self.nextCorrelationId();
            var fetchVersion = self._negotiateVersion(connection, globals.API_KEYS.OffsetFetchRequest, 10);
            var buffer, responseName, group, sentNames = Object.create(null);

            // v10 names topics by ID: by name (v9) unless every topic's ID is known
            if (requests) {
                fetchVersion = self._capVersionForTopicIds(fetchVersion, 10, requests);
            }

            if (fetchVersion >= 10) {
                buffer = self.protocol.write().OffsetFetchRequestV10({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groups: [{
                        groupId: groupId,
                        topics: requests ? requests.map(function (t) {
                            sentNames[self.topicIds[t.topicName]] = t.topicName;
                            return { topicId: self.topicIds[t.topicName], partitions: t.partitions };
                        }) : null
                    }],
                    requireStable: false
                }).result;
                responseName = 'OffsetFetchResponseV10';
            } else if (fetchVersion >= 8) {
                buffer = self.protocol.write().OffsetFetchRequestV8({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    apiVersion: fetchVersion,
                    groups: [{ groupId: groupId, topics: requests, apiVersion: fetchVersion }],
                    requireStable: false
                }).result;
                responseName = 'OffsetFetchResponseV8';
            } else if (fetchVersion >= 7) {
                buffer = self.protocol.write().OffsetFetchRequestV7({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    topics: requests,
                    requireStable: false
                }).result;
                responseName = 'OffsetFetchResponseV6';
            } else if (fetchVersion >= 6) {
                buffer = self.protocol.write().OffsetFetchRequestV6({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    topics: requests
                }).result;
                responseName = 'OffsetFetchResponseV6';
            } else if (fetchVersion >= 5) {
                buffer = self.protocol.write().OffsetFetchRequestV5({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    topics: requests
                }).result;
                responseName = 'OffsetFetchResponseV5';
            } else if (fetchVersion >= 3) {
                buffer = self.protocol.write().OffsetFetchRequestV3({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    topics: requests
                }).result;
                responseName = 'OffsetFetchResponseV3';
            } else if (fetchVersion >= 2) {
                buffer = self.protocol.write().OffsetFetchRequest({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    apiVersion: 2,
                    groupId: groupId,
                    topics: requests
                }).result;
                responseName = 'OffsetFetchResponseV2';
            } else {
                buffer = self.protocol.write().OffsetFetchRequest({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    apiVersion: 1,
                    groupId: groupId,
                    topics: requests
                }).result;
                responseName = 'OffsetFetchResponse';
            }

            return connection.send(correlationId, buffer).then(function (responseBuffer) {
                var result = self.protocol.read(responseBuffer)[responseName]().result;
                if (result.groups) {
                    // v8+ response: extract first group from groups array
                    group = result.groups[0];
                    if (group.error) {
                        throw group.error;
                    }
                    // v10 returns topicId instead of topicName — resolve by the IDs this request sent, then the cache
                    if (fetchVersion >= 10) {
                        group.topics.forEach(function (t) {
                            t.topicName = sentNames[t.topicId] || self.topicNames[t.topicId] || t.topicId;
                        });
                    }
                    return group.topics;
                }
                if (result.error) {
                    throw result.error;
                }
                return result.topics;
            }).catch(self._coordinatorCatch(self.updateGroupCoordinator, groupId, connection));
        })
        .then(_mapTopics);
    });
};

// close coordinator connection if 'NotCoordinatorForGroup' received
// not sure about 'GroupCoordinatorNotAvailable' or 'GroupLoadInProgress'..
// With `failed` (the connection a failed request used), only if the cache still holds that
// coordinator: a late failure on an old coordinator must not drop the one that replaced it
Client.prototype.updateGroupCoordinator = function (groupId, failed) {
    var self = this;
    var cached = self.groupCoordinators[groupId];

    if (failed && cached && cached.connection !== failed) {
        return Promise.resolve();
    }
    // remove from the cache synchronously so a concurrent _findGroupCoordinator
    // can't be handed the known-bad coordinator
    delete self.groupCoordinators[groupId];

    if (cached) {
        return cached.then(function (connection) {
            connection.close();
        })
        .catch(function (err) {
            self.warn('Failed to close group coordinator for', groupId, err);
        });
    }
    return Promise.resolve();
};

Client.prototype.updateTransactionCoordinator = function (transactionalId, failed) { // see updateGroupCoordinator
    var self = this;
    var cached = self.transactionCoordinators[transactionalId];

    if (failed && cached && cached.connection !== failed) {
        return Promise.resolve();
    }
    delete self.transactionCoordinators[transactionalId];

    if (cached) {
        return cached.then(function (connection) {
            connection.close();
        })
        .catch(function (err) {
            self.warn('Failed to close transaction coordinator for', transactionalId, err);
        });
    }
    return Promise.resolve();
};

Client.prototype._findGroupCoordinator = function (groupId) {
    var self = this, buffer, correlationId = self.nextCorrelationId();
    var coordMax = 0, responseName, lookup;

    if (self.groupCoordinators[groupId]) {
        return self.groupCoordinators[groupId];
    }

    // sent to every broker at once: the highest version all of them support
    coordMax = self._anyBrokerVersion(globals.API_KEYS.GroupCoordinatorRequest);

    if (coordMax >= 4) {
        buffer = self.protocol.write().FindCoordinatorRequestV4({
            correlationId: correlationId,
            clientId: self.options.clientId,
            apiVersion: Math.min(coordMax, 6),
            keyType: 0,
            coordinatorKeys: [groupId]
        }).result;
        responseName = 'FindCoordinatorResponseV4';
    } else if (coordMax >= 3) {
        buffer = self.protocol.write().FindCoordinatorRequestV3({
            correlationId: correlationId,
            clientId: self.options.clientId,
            key: groupId,
            coordinatorType: 0
        }).result;
        responseName = 'FindCoordinatorResponseV3';
    } else if (coordMax >= 2) {
        buffer = self.protocol.write().FindCoordinatorRequestV2({
            correlationId: correlationId,
            clientId: self.options.clientId,
            key: groupId,
            coordinatorType: 0
        }).result;
        responseName = 'FindCoordinatorResponse';
    } else if (coordMax >= 1) {
        buffer = self.protocol.write().FindCoordinatorRequest({
            correlationId: correlationId,
            clientId: self.options.clientId,
            key: groupId,
            coordinatorType: 0
        }).result;
        responseName = 'FindCoordinatorResponse';
    } else {
        buffer = self.protocol.write().GroupCoordinatorRequest({
            correlationId: correlationId,
            clientId: self.options.clientId,
            groupId: groupId
        }).result;
        responseName = 'GroupCoordinatorResponse';
    }

    lookup = self.groupCoordinators[groupId] = self._sendToAnyBroker(correlationId, buffer, function (responseBuffer) {
        var result = self.protocol.read(responseBuffer)[responseName]().result;
        var coord;
        if (result.coordinators) {
            coord = result.coordinators[0];
            if (coord.error) {
                throw coord.error;
            }
            return { coordinatorHost: coord.host, coordinatorPort: coord.port, coordinatorId: coord.nodeId };
        }
        if (result.error) {
            throw result.error;
        }
        return result;
    })
    .then(function (host) {
        var remapped, conn;
        if (self.finished) { // end() ran while the lookup was answered: open nothing now
            throw new errors.NoKafkaConnectionError(host.coordinatorHost + ':' + host.coordinatorPort, 'Client was ended');
        }
        remapped = self.checkBrokerRedirect(host.coordinatorHost, host.coordinatorPort);
        conn = self._createConnection(remapped.host, remapped.port);
        // which coordinator this cache entry holds (update*Coordinator), known from here on so
        // end() can close it while it still waits for its ApiVersions reply
        lookup.connection = conn;
        return self.apiVersionsRequest(conn).then(function () {
            return conn;
        });
    })
    .catch(function (err) {
        if (self.groupCoordinators[groupId] === lookup) { // not a newer lookup started after an invalidation
            delete self.groupCoordinators[groupId];
        }
        throw err;
    });

    return self.groupCoordinators[groupId];
};

Client.prototype.joinConsumerGroupRequest = function (groupId, memberId, sessionTimeout, strategies, rebalanceTimeout) {
    var self = this;

    return self._findGroupCoordinator(groupId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        var joinVersion = self._negotiateVersion(connection, globals.API_KEYS.JoinGroupRequest, 9);
        var buffer, responseName;

        if (joinVersion >= 8) {
            buffer = self.protocol.write()[joinVersion >= 9 ? 'JoinConsumerGroupRequestV9' : 'JoinConsumerGroupRequestV8']({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                sessionTimeout: sessionTimeout,
                rebalanceTimeout: rebalanceTimeout !== undefined ? rebalanceTimeout : sessionTimeout,
                memberId: memberId || '',
                groupInstanceId: self.options.groupInstanceId || null,
                groupProtocols: strategies,
                reason: ''
            }).result;
            responseName = joinVersion >= 9 ? 'JoinConsumerGroupResponseV9' : 'JoinConsumerGroupResponseV7';
        } else if (joinVersion >= 7) {
            buffer = self.protocol.write().JoinConsumerGroupRequestV7({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                sessionTimeout: sessionTimeout,
                rebalanceTimeout: rebalanceTimeout !== undefined ? rebalanceTimeout : sessionTimeout,
                memberId: memberId || '',
                groupInstanceId: self.options.groupInstanceId || null,
                groupProtocols: strategies
            }).result;
            responseName = 'JoinConsumerGroupResponseV7';
        } else if (joinVersion >= 6) {
            buffer = self.protocol.write().JoinConsumerGroupRequestV6({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                sessionTimeout: sessionTimeout,
                rebalanceTimeout: rebalanceTimeout !== undefined ? rebalanceTimeout : sessionTimeout,
                memberId: memberId || '',
                groupInstanceId: self.options.groupInstanceId || null,
                groupProtocols: strategies
            }).result;
            responseName = 'JoinConsumerGroupResponseV6';
        } else if (joinVersion >= 5) {
            buffer = self.protocol.write().JoinConsumerGroupRequestV5({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                sessionTimeout: sessionTimeout,
                rebalanceTimeout: rebalanceTimeout !== undefined ? rebalanceTimeout : sessionTimeout,
                memberId: memberId || '',
                groupInstanceId: self.options.groupInstanceId || null,
                groupProtocols: strategies
            }).result;
            responseName = 'JoinConsumerGroupResponseV5';
        } else if (joinVersion >= 3) {
            buffer = self.protocol.write().JoinConsumerGroupRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                sessionTimeout: sessionTimeout,
                rebalanceTimeout: rebalanceTimeout !== undefined ? rebalanceTimeout : sessionTimeout,
                memberId: memberId || '',
                groupProtocols: strategies
            }).result;
            responseName = 'JoinConsumerGroupResponseV3';
        } else if (joinVersion >= 1) {
            buffer = self.protocol.write().JoinConsumerGroupRequestV1({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                sessionTimeout: sessionTimeout,
                rebalanceTimeout: rebalanceTimeout !== undefined ? rebalanceTimeout : sessionTimeout,
                memberId: memberId || '',
                groupProtocols: strategies
            }).result;
            responseName = 'JoinConsumerGroupResponse';
        } else {
            buffer = self.protocol.write().JoinConsumerGroupRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                sessionTimeout: sessionTimeout,
                memberId: memberId || '',
                groupProtocols: strategies
            }).result;
            responseName = 'JoinConsumerGroupResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer)[responseName]().result;
            if (result.error) {
                // KIP-394: broker returns MemberIdRequired with the assigned memberId
                if (result.error.code === 'MemberIdRequired' && result.memberId) {
                    result.error.memberId = result.memberId;
                }
                throw result.error;
            }
            return result;
        });
    });
};

Client.prototype.heartbeatRequest = function (groupId, memberId, generationId) {
    var self = this;

    return self._findGroupCoordinator(groupId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        var hbVersion = self._negotiateVersion(connection, globals.API_KEYS.HeartbeatRequest, 4);
        var buffer, responseName;

        if (hbVersion >= 4) {
            buffer = self.protocol.write().HeartbeatRequestV4({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId,
                groupInstanceId: self.options.groupInstanceId || null
            }).result;
            responseName = 'HeartbeatResponseV4';
        } else if (hbVersion >= 3) {
            buffer = self.protocol.write().HeartbeatRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId,
                groupInstanceId: self.options.groupInstanceId || null
            }).result;
            responseName = 'HeartbeatResponseV1'; // v3 response same as v1
        } else if (hbVersion >= 2) {
            buffer = self.protocol.write().HeartbeatRequestV2({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId
            }).result;
            responseName = 'HeartbeatResponseV1'; // v2 response same as v1
        } else if (hbVersion >= 1) {
            buffer = self.protocol.write().HeartbeatRequestV1({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId
            }).result;
            responseName = 'HeartbeatResponseV1';
        } else {
            buffer = self.protocol.write().HeartbeatRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId
            }).result;
            responseName = 'HeartbeatResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer)[responseName]().result;
            if (result.error) {
                throw result.error;
            }
            return result;
        });
    });
};

Client.prototype.syncConsumerGroupRequest = function (groupId, memberId, generationId, groupAssignment, protocolName) {
    var self = this;

    return self._findGroupCoordinator(groupId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        var syncVersion = self._negotiateVersion(connection, globals.API_KEYS.SyncGroupRequest, 5);
        var buffer, responseName;

        if (syncVersion >= 5) {
            buffer = self.protocol.write().SyncConsumerGroupRequestV5({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId,
                groupInstanceId: self.options.groupInstanceId || null,
                protocolType: 'consumer',
                protocolName: protocolName || null,
                groupAssignment: groupAssignment
            }).result;
            responseName = 'SyncConsumerGroupResponseV5';
        } else if (syncVersion >= 4) {
            buffer = self.protocol.write().SyncConsumerGroupRequestV4({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId,
                groupInstanceId: self.options.groupInstanceId || null,
                groupAssignment: groupAssignment
            }).result;
            responseName = 'SyncConsumerGroupResponseV4';
        } else if (syncVersion >= 3) {
            buffer = self.protocol.write().SyncConsumerGroupRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId,
                groupInstanceId: self.options.groupInstanceId || null,
                groupAssignment: groupAssignment
            }).result;
            responseName = 'SyncConsumerGroupResponseV1'; // v3 response same as v1
        } else if (syncVersion >= 2) {
            buffer = self.protocol.write().SyncConsumerGroupRequestV2({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId,
                groupAssignment: groupAssignment
            }).result;
            responseName = 'SyncConsumerGroupResponseV1'; // v2 response same as v1
        } else if (syncVersion >= 1) {
            buffer = self.protocol.write().SyncConsumerGroupRequestV1({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId,
                groupAssignment: groupAssignment
            }).result;
            responseName = 'SyncConsumerGroupResponseV1';
        } else {
            buffer = self.protocol.write().SyncConsumerGroupRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                generationId: generationId,
                groupAssignment: groupAssignment
            }).result;
            responseName = 'SyncConsumerGroupResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer)[responseName]().result;
            if (result.error) {
                throw result.error;
            }
            return result;
        });
    });
};

Client.prototype.leaveGroupRequest = function (groupId, memberId) {
    var self = this;

    return self._findGroupCoordinator(groupId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        var leaveVersion = self._negotiateVersion(connection, globals.API_KEYS.LeaveGroupRequest, 5);
        var buffer, responseName;

        if (leaveVersion >= 5) {
            buffer = self.protocol.write().LeaveGroupRequestV5({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                members: [{ memberId: memberId || '', groupInstanceId: self.options.groupInstanceId || null, reason: null }]
            }).result;
            responseName = 'LeaveGroupResponseV4';
        } else if (leaveVersion >= 4) {
            buffer = self.protocol.write().LeaveGroupRequestV4({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                members: [{ memberId: memberId || '', groupInstanceId: self.options.groupInstanceId || null }]
            }).result;
            responseName = 'LeaveGroupResponseV4';
        } else if (leaveVersion >= 3) {
            buffer = self.protocol.write().LeaveGroupRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                members: [{ memberId: memberId || '', groupInstanceId: self.options.groupInstanceId || null }]
            }).result;
            responseName = 'LeaveGroupResponseV3';
        } else if (leaveVersion >= 2) {
            buffer = self.protocol.write().LeaveGroupRequestV2({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId
            }).result;
            responseName = 'LeaveGroupResponseV1'; // v2 response same as v1
        } else if (leaveVersion >= 1) {
            buffer = self.protocol.write().LeaveGroupRequestV1({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId
            }).result;
            responseName = 'LeaveGroupResponseV1';
        } else {
            buffer = self.protocol.write().LeaveGroupRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId
            }).result;
            responseName = 'LeaveGroupResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer)[responseName]().result;
            if (result.error) {
                throw result.error;
            }
            return result;
        });
    });
};

Client.prototype.offsetCommitRequestV2 = function (groupId, memberId, generationId, requests) {
    var self = this;

    return self._waitMetadata().then(function () {
        return self._findGroupCoordinator(groupId).then(function (connection) {
            var correlationId = self.nextCorrelationId();
            var commitVersion = self._negotiateVersion(connection, globals.API_KEYS.OffsetCommitRequest, 10);
            var buffer, responseName, sentNames = Object.create(null);

            // v10 names topics by ID: by name (v9) unless every topic's ID is known
            commitVersion = self._capVersionForTopicIds(commitVersion, 10, requests);

            if (commitVersion >= 10) {
                buffer = self.protocol.write().OffsetCommitRequestV10({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    generationId: generationId,
                    memberId: memberId,
                    groupInstanceId: self.options.groupInstanceId || null,
                    topics: requests.map(function (t) {
                        sentNames[self.topicIds[t.topicName]] = t.topicName;
                        return {
                            topicId: self.topicIds[t.topicName],
                            partitions: t.partitions
                        };
                    })
                }).result;
                responseName = 'OffsetCommitResponseV10';
            } else if (commitVersion >= 9) {
                buffer = self.protocol.write().OffsetCommitRequestV9({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    generationId: generationId,
                    memberId: memberId,
                    groupInstanceId: self.options.groupInstanceId || null,
                    topics: requests
                }).result;
                responseName = 'OffsetCommitResponseV8'; // v9 response same as v8
            } else if (commitVersion >= 8) {
                buffer = self.protocol.write().OffsetCommitRequestV8({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    generationId: generationId,
                    memberId: memberId,
                    groupInstanceId: self.options.groupInstanceId || null,
                    topics: requests
                }).result;
                responseName = 'OffsetCommitResponseV8';
            } else if (commitVersion >= 7) {
                buffer = self.protocol.write().OffsetCommitRequestV7({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    generationId: generationId,
                    memberId: memberId,
                    groupInstanceId: self.options.groupInstanceId || null,
                    topics: requests
                }).result;
                responseName = 'OffsetCommitResponseV6'; // v7 response same as v6
            } else if (commitVersion >= 6) {
                buffer = self.protocol.write().OffsetCommitRequestV6({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    generationId: generationId,
                    memberId: memberId,
                    topics: requests
                }).result;
                responseName = 'OffsetCommitResponseV6';
            } else if (commitVersion >= 3) {
                buffer = self.protocol.write().OffsetCommitRequestV3({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    generationId: generationId,
                    memberId: memberId,
                    retentionTime: self.options.retentionTime,
                    topics: requests
                }).result;
                responseName = 'OffsetCommitResponseV3';
            } else {
                buffer = self.protocol.write().OffsetCommitRequestV2({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    groupId: groupId,
                    generationId: generationId,
                    memberId: memberId,
                    retentionTime: self.options.retentionTime,
                    topics: requests
                }).result;
                responseName = 'OffsetCommitResponse';
            }

            return connection.send(correlationId, buffer).then(function (responseBuffer) {
                var topics = self.protocol.read(responseBuffer)[responseName]().result.topics;
                // v10 returns topicId instead of topicName — resolve by the IDs this request sent, then the cache
                if (commitVersion >= 10) {
                    topics.forEach(function (t) {
                        t.topicName = sentNames[t.topicId] || self.topicNames[t.topicId] || t.topicId;
                    });
                }
                return topics;
            });
        })
        .then(_mapTopics);
    });
};

Client.prototype.listGroupsRequest = function () {
    var self = this;

    return self.updateMetadata().then(function () {
        return Promise.all(Object.values(self.brokerConnections).map(function (connection) {
            var correlationId = self.nextCorrelationId();
            var listVersion = self._negotiateVersion(connection, globals.API_KEYS.ListGroupsRequest, 5);
            var buffer, responseName;

            if (listVersion >= 5) {
                buffer = self.protocol.write().ListGroupsRequestV5({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    statesFilter: [],
                    typesFilter: []
                }).result;
                responseName = 'ListGroupResponseV5';
            } else if (listVersion >= 4) {
                buffer = self.protocol.write().ListGroupsRequestV4({
                    correlationId: correlationId,
                    clientId: self.options.clientId,
                    statesFilter: []
                }).result;
                responseName = 'ListGroupResponseV4';
            } else if (listVersion >= 3) {
                buffer = self.protocol.write().ListGroupsRequestV3({
                    correlationId: correlationId,
                    clientId: self.options.clientId
                }).result;
                responseName = 'ListGroupResponseV3';
            } else if (listVersion >= 2) {
                buffer = self.protocol.write().ListGroupsRequestV2({
                    correlationId: correlationId,
                    clientId: self.options.clientId
                }).result;
                responseName = 'ListGroupResponseV1'; // v2 response same as v1
            } else if (listVersion >= 1) {
                buffer = self.protocol.write().ListGroupsRequestV1({
                    correlationId: correlationId,
                    clientId: self.options.clientId
                }).result;
                responseName = 'ListGroupResponseV1';
            } else {
                buffer = self.protocol.write().ListGroupsRequest({
                    correlationId: correlationId,
                    clientId: self.options.clientId
                }).result;
                responseName = 'ListGroupResponse';
            }

            return connection.send(correlationId, buffer).then(function (responseBuffer) {
                return self.protocol.read(responseBuffer)[responseName]().result.groups;
            });
        }));
    }).then(function (r) { return [].concat.apply([], r); });
};

Client.prototype.describeGroupRequest = function (groupId) {
    var self = this;

    return self._findGroupCoordinator(groupId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        var describeVersion = self._negotiateVersion(connection, globals.API_KEYS.DescribeGroupsRequest, 6);
        var buffer, responseName;

        if (describeVersion >= 6) {
            buffer = self.protocol.write().DescribeGroupRequestV6({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groups: [groupId]
            }).result;
            responseName = 'DescribeGroupResponseV6';
        } else if (describeVersion >= 5) {
            buffer = self.protocol.write().DescribeGroupRequestV5({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groups: [groupId]
            }).result;
            responseName = 'DescribeGroupResponseV5';
        } else if (describeVersion >= 4) {
            buffer = self.protocol.write().DescribeGroupRequestV4({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groups: [groupId]
            }).result;
            responseName = 'DescribeGroupResponseV4';
        } else if (describeVersion >= 3) {
            buffer = self.protocol.write().DescribeGroupRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groups: [groupId]
            }).result;
            responseName = 'DescribeGroupResponseV3';
        } else if (describeVersion >= 2) {
            buffer = self.protocol.write().DescribeGroupRequestV2({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groups: [groupId]
            }).result;
            responseName = 'DescribeGroupResponseV1'; // v2 response same as v1
        } else if (describeVersion >= 1) {
            buffer = self.protocol.write().DescribeGroupRequestV1({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groups: [groupId]
            }).result;
            responseName = 'DescribeGroupResponseV1';
        } else {
            buffer = self.protocol.write().DescribeGroupRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groups: [groupId]
            }).result;
            responseName = 'DescribeGroupResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var group = self.protocol.read(responseBuffer)[responseName]().result.groups[0];
            if (_coordinatorLost(group.error)) { // reported in the group, not thrown
                self.updateGroupCoordinator(groupId, connection);
            }
            return group;
        }).catch(self._coordinatorCatch(self.updateGroupCoordinator, groupId, connection));
    });
};

// Decodes one partition's RecordBatches like the Java client's CompletedFetch:
// drops records below fetchOffset (brokers return whole batches), control batches
// and aborted transactions (abortedTransactions is only sent under read_committed).
// nextOffset is where the next fetch starts. A batch that fails to decode ends the
// result so the position can't move past it; if it is the first batch, the failure
// is returned as `error`. Batches decode one at a time, and the result also ends once
// they have inflated to maxOutputSize together (the cap is per batch: a response of
// batches each under it held gigabytes); the rest wait for the next fetch.
Client.prototype._decompressRecordBatches = function (batches, fetchOffset, abortedTransactions) {
    var self = this, inflated = 0;
    var decompress = self.options.asyncCompression ? compression.decompressAsync : compression.decompress;

    function _decode(batch, dropped) {
        var header = batch.header;

        // sync decompressors throw instead of rejecting; a batch that failed its CRC
        // check is not decompressed at all, nor is one that is dropped anyway
        return Promise.resolve().then(function () {
            if (batch.error) { throw batch.error; }
            if (dropped) { return null; }
            return (header.codec > 0) ? decompress(batch.recordsRaw, header.codec) : batch.recordsRaw;
        })
        .then(function (buf) {
            // parse individual Record entries
            var records = [], reader, i, rec;
            var logAppendTime = (header.attributes & 0x08) !== 0; // the broker's append time, for every record
            if (buf === null) { return records; }
            if (header.codec > 0) { inflated += buf.length; }
            reader = self.protocol.read(buf);
            for (i = 0; i < header.recordCount; i++) {
                rec = reader.Record().result;
                records.push({
                    offset: header.baseOffset + rec.offsetDelta,
                    messageSize: rec.length,
                    message: {
                        key: rec.key,
                        value: rec.value,
                        timestamp: logAppendTime ? header.maxTimestamp : header.firstTimestamp + rec.timestampDelta,
                        headers: rec.headers || [],
                        attributes: { codec: 0 }
                    }
                });
            }
            return records;
        })
        .catch(function (err) { // logged by the caller, once per partition
            return err instanceof Error ? err : new Error(String(err));
        });
    }

    // control batches first: their abort markers decide which later batches are aborted
    return Promise.all(batches.map(function (batch) {
        return (batch.header.attributes & 0x20) ? _decode(batch) : null;
    })).then(function (controls) {
        var aborted = (abortedTransactions || []).slice().sort(function (a, b) { return a.firstOffset - b.firstOffset; });
        var abortedPids = {}, a = 0;
        // an aborted transaction's batches are dropped before they are decompressed, so
        // one that can't be decoded (codec, maxOutputSize) doesn't stall the partition
        var dropped = batches.map(function (batch, i) {
            var header = batch.header, recs = controls[i];
            while (a < aborted.length && aborted[a].firstOffset < header.baseOffset + header.lastOffsetDelta + 1) {
                abortedPids[aborted[a++].producerId] = true;
            }
            if (header.attributes & 0x20) { // control batch; an abort marker closes that producer's aborted txn
                if (Array.isArray(recs) && recs.length && recs[0].message.key && recs[0].message.key.length >= 4 && recs[0].message.key.readInt16BE(2) === 0) {
                    delete abortedPids[header.producerId];
                }
                return true;
            }
            return Boolean((header.attributes & 0x10) && abortedPids[header.producerId]);
        });

        // the first batch always decodes, so the partition progresses
        function _decodeFrom(i, decoded) {
            if (i === batches.length || (i > 0 && inflated >= compression.maxOutputSize)) {
                return decoded;
            }
            return Promise.resolve(controls[i] || _decode(batches[i], dropped[i])).then(function (recs) {
                decoded.push(recs);
                return Array.isArray(recs) ? _decodeFrom(i + 1, decoded) : decoded; // a failure ends it anyway
            });
        }

        return _decodeFrom(0, []).then(function (decoded) {
            var messageSet = [], nextOffset = fetchOffset, i, j, header, recs, end;

            for (i = 0; i < decoded.length; i++) {
                header = batches[i].header;
                recs = decoded[i];
                if (!Array.isArray(recs)) {
                    return i === 0 ? { messageSet: [], nextOffset: nextOffset, error: recs } : { messageSet: messageSet, nextOffset: nextOffset };
                }
                end = header.baseOffset + header.lastOffsetDelta + 1;
                if (!dropped[i]) {
                    for (j = 0; j < recs.length; j++) {
                        if (!(recs[j].offset < fetchOffset)) { messageSet.push(recs[j]); }
                    }
                }
                if (!(nextOffset >= end)) { nextOffset = end; } // never backwards, whatever the broker sends
            }
            return { messageSet: messageSet, nextOffset: nextOffset };
        });
    });
};

Client.prototype._decompressMessageSet = function (message, wrapperOffset) {
    var self = this;
    var decompress = self.options.asyncCompression ? compression.decompressAsync : compression.decompress;

    return decompress(message.value, message.attributes.codec).then(function (buffer) {
        var messages = self.protocol.read(buffer).MessageSet(null, buffer.length).result, last;
        // the reader drops a short trailing entry: its offsets would be rebased wrong, and the share
        // consumer would take the missing ones for gaps. Complete entries fill the buffer exactly
        if (messages.reduce(function (n, m) { return n + (m.message && !m._partial ? 12 + m.messageSize : Infinity); }, 0) !== buffer.length) {
            throw new Error('Truncated compressed legacy message set');
        }
        if (messages.length === 0) { // invalid, as Kafka holds it: its offsets are not gaps to acknowledge
            throw new Error('Empty compressed legacy message set');
        }
        if (messages.some(function (m) { return m.message.crcError; })) {
            throw _legacyCrcError();
        }
        if (message.attributes._raw & 0x08) { // LogAppendTime: the wrapper holds the broker's append time
            messages.forEach(function (m) { m.message.timestamp = message.timestamp; });
        }
        // magic 1 (KIP-31): inner offsets are relative, the wrapper's is the last inner message's
        // absolute offset, as Java's AbstractLegacyRecordBatch resolves them
        if (message.magicByte >= 1 && wrapperOffset !== undefined && messages.length > 0) {
            last = messages[messages.length - 1].offset;
            messages.forEach(function (m) { m.offset = wrapperOffset - last + m.offset; });
        }
        return messages;
    });
};

Client.prototype._compressMessageSet = function (messageSet, codec, compressionLevel) {
    var self = this, buffer;
    var compress = self.options.asyncCompression ? compression.compressAsync : compression.compress;

    if (codec === 0) { return Promise.resolve(messageSet); }
    // a copy: the writer's buffer is shared, and the next request overwrites it before an
    // async compressor (gzip, snappy) has read it
    buffer = Buffer.from(self.protocol.write().MessageSet(messageSet).result);

    return compress(buffer, codec, compressionLevel).then(function (_buffer) {
        return [{
            offset: 0,
            message: {
                value: _buffer,
                attributes: {
                    codec: codec
                }
            }
        }];
    })
    .catch(function (err) {
        self.warn('Failed to compress messageSet', err);
        return messageSet;
    });
};

Client.prototype.apiVersionsRequest = function (connection) {
    var self = this, correlationId = self.nextCorrelationId();

    // Always send v0 request for bootstrap compatibility — broker responds with v0 format
    var buffer = self.protocol.write().ApiVersionsRequest({
        correlationId: correlationId,
        clientId: self.options.clientId
    }).result;

    return connection.send(correlationId, buffer).then(function (responseBuffer) {
        var result = self.protocol.read(responseBuffer).ApiVersionsResponse().result;
        var versionMap = {};
        if (!result.error && result.apiVersions) {
            result.apiVersions.forEach(function (v) {
                versionMap[v.apiKey] = { min: v.minVersion, max: v.maxVersion };
            });
        }
        connection.apiVersions = versionMap;
        return versionMap;
    })
    .catch(function (err) {
        if (err instanceof errors.NoKafkaConnectionError) {
            self.warn('apiVersionsRequest failed for', connection.server(), ':', err.message);
            if (!/closed connection/i.test(err.message)) {
                // pure transport failure (refused/timeout) — leave null so version
                // discovery is retried on the next metadata refresh instead of
                // permanently pinning this broker to v0 protocol
                connection.apiVersions = null;
                return null;
            }
        }
        // pre-0.10 brokers close the connection on ApiVersions — genuine v0 era
        connection.apiVersions = {};
        return {};
    });
};

Client.prototype.initProducerIdRequest = function (transactionalId, transactionTimeout, connection) {
    var self = this, correlationId = self.nextCorrelationId();
    var initPidMax = 0, buffer;

    // sent to every broker at once: the highest version all of them support
    initPidMax = self._anyBrokerVersion(globals.API_KEYS.InitProducerIdRequest);

    // v6 (KIP-939, 2PC) is not used: its response carries fields the v2 reader doesn't know
    if (initPidMax >= 3) {
        buffer = self.protocol.write().InitProducerIdRequestV3({
            correlationId: correlationId,
            clientId: self.options.clientId,
            apiVersion: Math.min(initPidMax, 5),
            transactionalId: transactionalId || null,
            transactionTimeoutMs: transactionTimeout || 0,
            producerId: self.producerId,
            producerEpoch: self.producerEpoch
        }).result;
    } else if (initPidMax >= 2) {
        buffer = self.protocol.write().InitProducerIdRequestV2({
            correlationId: correlationId,
            clientId: self.options.clientId,
            transactionalId: transactionalId || null,
            transactionTimeoutMs: transactionTimeout || 0
        }).result;
    } else if (initPidMax >= 1) {
        buffer = self.protocol.write().InitProducerIdRequestV1({
            correlationId: correlationId,
            clientId: self.options.clientId,
            transactionalId: transactionalId || null,
            transactionTimeoutMs: transactionTimeout || 0
        }).result;
    } else {
        buffer = self.protocol.write().InitProducerIdRequest({
            correlationId: correlationId,
            clientId: self.options.clientId,
            transactionalId: transactionalId || null,
            transactionTimeoutMs: transactionTimeout || 0
        }).result;
    }

    function _parseResponse(responseBuffer) {
        var responseName = initPidMax >= 2 ? 'InitProducerIdResponseV2' : 'InitProducerIdResponse';
        var result = self.protocol.read(responseBuffer)[responseName]().result;
        if (result.error) {
            throw result.error;
        }
        // convert Int64BE to number
        if (typeof result.producerId === 'object' && result.producerId.toNumber) {
            result.producerId = result.producerId.toNumber();
        }
        return { producerId: result.producerId, producerEpoch: result.producerEpoch };
    }

    if (connection) { // the transaction coordinator
        return connection.send(correlationId, buffer).then(_parseResponse)
            .catch(self._coordinatorCatch(self.updateTransactionCoordinator, transactionalId, connection));
    }

    return self._sendToAnyBroker(correlationId, buffer, _parseResponse);
};

Client.prototype._findTransactionCoordinator = function (transactionalId) {
    var self = this, buffer, correlationId = self.nextCorrelationId();
    var coordMax = 0, txnResponseName, lookup;

    if (self.transactionCoordinators[transactionalId]) {
        return self.transactionCoordinators[transactionalId];
    }

    // sent to every broker at once: the highest version all of them support
    coordMax = self._anyBrokerVersion(globals.API_KEYS.GroupCoordinatorRequest);
    if (coordMax >= 4) {
        buffer = self.protocol.write().FindCoordinatorRequestV4({
            correlationId: correlationId,
            clientId: self.options.clientId,
            apiVersion: Math.min(coordMax, 6),
            keyType: 1,
            coordinatorKeys: [transactionalId]
        }).result;
        txnResponseName = 'FindCoordinatorResponseV4';
    } else if (coordMax >= 3) {
        buffer = self.protocol.write().FindCoordinatorRequestV3({
            correlationId: correlationId,
            clientId: self.options.clientId,
            key: transactionalId,
            coordinatorType: 1
        }).result;
        txnResponseName = 'FindCoordinatorResponseV3';
    } else if (coordMax >= 2) {
        buffer = self.protocol.write().FindCoordinatorRequestV2({
            correlationId: correlationId,
            clientId: self.options.clientId,
            key: transactionalId,
            coordinatorType: 1
        }).result;
        txnResponseName = 'FindCoordinatorResponse';
    } else if (coordMax >= 1) {
        buffer = self.protocol.write().FindCoordinatorRequest({
            correlationId: correlationId,
            clientId: self.options.clientId,
            key: transactionalId,
            coordinatorType: 1
        }).result;
        txnResponseName = 'FindCoordinatorResponse';
    } else {
        return Promise.reject(new Error('Transactions require FindCoordinator v1+ (coordinatorType support). Broker only supports v0.'));
    }

    lookup = self.transactionCoordinators[transactionalId] = self._sendToAnyBroker(correlationId, buffer, function (responseBuffer) {
        var result = self.protocol.read(responseBuffer)[txnResponseName]().result;
        var coord;
        if (result.coordinators) {
            coord = result.coordinators[0];
            if (coord.error) {
                throw coord.error;
            }
            return { coordinatorHost: coord.host, coordinatorPort: coord.port, coordinatorId: coord.nodeId };
        }
        if (result.error) {
            throw result.error;
        }
        return result;
    })
    .then(function (host) {
        var remapped, conn;
        if (self.finished) { // end() ran while the lookup was answered: open nothing now
            throw new errors.NoKafkaConnectionError(host.coordinatorHost + ':' + host.coordinatorPort, 'Client was ended');
        }
        remapped = self.checkBrokerRedirect(host.coordinatorHost, host.coordinatorPort);
        conn = self._createConnection(remapped.host, remapped.port);
        // which coordinator this cache entry holds (update*Coordinator), known from here on so
        // end() can close it while it still waits for its ApiVersions reply
        lookup.connection = conn;
        return self.apiVersionsRequest(conn).then(function () {
            return conn;
        });
    })
    .catch(function (err) {
        if (self.transactionCoordinators[transactionalId] === lookup) { // not a newer lookup started after an invalidation
            delete self.transactionCoordinators[transactionalId];
        }
        throw err;
    });

    return self.transactionCoordinators[transactionalId];
};

Client.prototype.addPartitionsToTxnRequest = function (transactionalId, producerId, producerEpoch, topics) {
    var self = this;

    return self._findTransactionCoordinator(transactionalId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        var txnVersion = self._negotiateVersion(connection, globals.API_KEYS.AddPartitionsToTxnRequest, 3);
        var buffer, responseName;

        if (txnVersion >= 3) {
            buffer = self.protocol.write().AddPartitionsToTxnRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                transactionalId: transactionalId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                topics: topics
            }).result;
            responseName = 'AddPartitionsToTxnResponseV3';
        } else {
            buffer = self.protocol.write().AddPartitionsToTxnRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                apiVersion: txnVersion,
                transactionalId: transactionalId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                topics: topics
            }).result;
            responseName = 'AddPartitionsToTxnResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer)[responseName]().result;
            // check for per-partition errors
            result.results.forEach(function (topicResult) {
                topicResult.partitions.forEach(function (p) {
                    if (p.error) {
                        throw p.error;
                    }
                });
            });
            return result;
        }).catch(self._coordinatorCatch(self.updateTransactionCoordinator, transactionalId, connection));
    });
};

Client.prototype.addOffsetsToTxnRequest = function (transactionalId, producerId, producerEpoch, groupId) {
    var self = this;

    return self._findTransactionCoordinator(transactionalId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        var txnVersion = self._negotiateVersion(connection, globals.API_KEYS.AddOffsetsToTxnRequest, 4);
        var buffer, responseName;

        if (txnVersion >= 4) {
            buffer = self.protocol.write().AddOffsetsToTxnRequestV4({
                correlationId: correlationId,
                clientId: self.options.clientId,
                transactionalId: transactionalId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                groupId: groupId
            }).result;
            responseName = 'AddOffsetsToTxnResponseV3'; // v4 response same as v3
        } else if (txnVersion >= 3) {
            buffer = self.protocol.write().AddOffsetsToTxnRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                transactionalId: transactionalId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                groupId: groupId
            }).result;
            responseName = 'AddOffsetsToTxnResponseV3';
        } else {
            buffer = self.protocol.write().AddOffsetsToTxnRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                apiVersion: txnVersion,
                transactionalId: transactionalId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                groupId: groupId
            }).result;
            responseName = 'AddOffsetsToTxnResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer)[responseName]().result;
            if (result.error) {
                throw result.error;
            }
            return result;
        }).catch(self._coordinatorCatch(self.updateTransactionCoordinator, transactionalId, connection));
    });
};

Client.prototype.endTxnRequest = function (transactionalId, producerId, producerEpoch, committed) {
    var self = this;

    return self._findTransactionCoordinator(transactionalId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        var txnVersion = self._negotiateVersion(connection, globals.API_KEYS.EndTxnRequest, 5);
        var buffer, responseName;

        if (txnVersion >= 4) {
            buffer = self.protocol.write().EndTxnRequestV4({
                correlationId: correlationId,
                clientId: self.options.clientId,
                apiVersion: txnVersion,
                transactionalId: transactionalId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                committed: committed
            }).result;
            responseName = txnVersion >= 5 ? 'EndTxnResponseV5' : 'EndTxnResponseV3';
        } else if (txnVersion >= 3) {
            buffer = self.protocol.write().EndTxnRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                transactionalId: transactionalId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                committed: committed
            }).result;
            responseName = 'EndTxnResponseV3';
        } else {
            buffer = self.protocol.write().EndTxnRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                apiVersion: txnVersion,
                transactionalId: transactionalId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                committed: committed
            }).result;
            responseName = 'EndTxnResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer)[responseName]().result;
            if (result.error) {
                throw result.error;
            }
            // EndTxn v5+: broker returns new producer epoch per transaction
            if (txnVersion >= 5 && result.producerEpoch !== undefined) {
                // Int64BE decodes to a Long — keep producerId a plain number
                self.producerId = (result.producerId && typeof result.producerId === 'object' && result.producerId.toNumber)
                    ? result.producerId.toNumber()
                    : result.producerId;
                self.producerEpoch = result.producerEpoch;
            }
            return result;
        }).catch(self._coordinatorCatch(self.updateTransactionCoordinator, transactionalId, connection));
    });
};

Client.prototype.txnOffsetCommitRequest = function (transactionalId, groupId, producerId, producerEpoch, offsets) {
    var self = this;

    return self._findGroupCoordinator(groupId).then(function (connection) {
        var correlationId = self.nextCorrelationId();
        // group offsets by topic
        var topicGroups = utils.groupBy(offsets, function (o) { return o.topic; });
        var topics = Object.keys(topicGroups).map(function (topic) {
            return {
                topic: topic,
                partitions: topicGroups[topic].map(function (p) {
                    return { partition: p.partition, offset: p.offset, metadata: p.metadata || null };
                })
            };
        });

        var txnVersion = self._negotiateVersion(connection, globals.API_KEYS.TxnOffsetCommitRequest, 5);
        var buffer, responseName;

        if (txnVersion >= 4) {
            buffer = self.protocol.write().TxnOffsetCommitRequestV4({
                correlationId: correlationId,
                clientId: self.options.clientId,
                apiVersion: txnVersion,
                transactionalId: transactionalId,
                groupId: groupId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                generationId: -1,
                memberId: '',
                groupInstanceId: null,
                topics: topics
            }).result;
            responseName = 'TxnOffsetCommitResponseV3'; // v4/v5 response same as v3
        } else if (txnVersion >= 3) {
            buffer = self.protocol.write().TxnOffsetCommitRequestV3({
                correlationId: correlationId,
                clientId: self.options.clientId,
                transactionalId: transactionalId,
                groupId: groupId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                generationId: -1,
                memberId: '',
                groupInstanceId: null,
                topics: topics
            }).result;
            responseName = 'TxnOffsetCommitResponseV3';
        } else if (txnVersion >= 2) {
            buffer = self.protocol.write().TxnOffsetCommitRequestV2({
                correlationId: correlationId,
                clientId: self.options.clientId,
                apiVersion: txnVersion,
                transactionalId: transactionalId,
                groupId: groupId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                topics: topics
            }).result;
            responseName = 'TxnOffsetCommitResponse';
        } else {
            buffer = self.protocol.write().TxnOffsetCommitRequest({
                correlationId: correlationId,
                clientId: self.options.clientId,
                apiVersion: txnVersion,
                transactionalId: transactionalId,
                groupId: groupId,
                producerId: producerId,
                producerEpoch: producerEpoch,
                topics: topics
            }).result;
            responseName = 'TxnOffsetCommitResponse';
        }

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer)[responseName]().result;
            // check for per-partition errors
            result.results.forEach(function (topicResult) {
                topicResult.partitions.forEach(function (p) {
                    if (p.error) {
                        throw p.error;
                    }
                });
            });
            return result;
        }).catch(self._coordinatorCatch(self.updateGroupCoordinator, groupId, connection));
    });
};

Client.prototype._applyLeaderHints = function (topics, nodeEndpoints) {
    var self = this;
    var versionPromises = [];

    // Create broker connections from nodeEndpoints if missing
    if (nodeEndpoints && nodeEndpoints.length) {
        nodeEndpoints.forEach(function (ep) {
            var remapped;
            if (!self.brokerConnections[ep.nodeId]) {
                remapped = self.checkBrokerRedirect(ep.host, ep.port);
                self.brokerConnections[ep.nodeId] = self._createConnection(remapped.host, remapped.port);
                if (ep.rack) {
                    self.brokerRacks[ep.nodeId] = ep.rack;
                }
                versionPromises.push(
                    Promise.resolve(self.apiVersionsRequest(self.brokerConnections[ep.nodeId])).catch(function (err) {
                        self.warn('Failed to discover API versions for node', ep.nodeId, err);
                    })
                );
            }
        });
    }

    // Update topicMetadata leader from currentLeader hints
    topics.forEach(function (t) {
        var topicName = t.topicName;
        if (!topicName || !self.topicMetadata[topicName]) {
            return;
        }
        t.partitions.forEach(function (p) {
            if (p.currentLeader && p.currentLeader.leaderId >= 0 &&
                self.topicMetadata[topicName][p.partition]) {
                self.topicMetadata[topicName][p.partition].leader = p.currentLeader.leaderId;
            }
        });
    });

    // Wait for API version discovery on new connections before returning
    if (versionPromises.length > 0) {
        return Promise.all(versionPromises);
    }
    return undefined;
};

// ============================
// KIP-932: Share Groups
// ============================

Client.prototype.updateShareCoordinator = function (groupId) {
    var self = this;
    var cached = self.shareCoordinators[groupId];

    delete self.shareCoordinators[groupId];

    if (cached) {
        return cached.then(function (connection) {
            connection.close();
        })
        .catch(function (err) {
            self.warn('Failed to close share coordinator for', groupId, err);
        });
    }
    return Promise.resolve();
};

Client.prototype._findShareCoordinator = function (groupId) {
    var self = this, buffer, correlationId = self.nextCorrelationId();
    var coordMax = 0, responseName, lookup;

    if (self.shareCoordinators[groupId]) {
        return self.shareCoordinators[groupId];
    }

    // sent to every broker at once: the highest version all of them support
    coordMax = self._anyBrokerVersion(globals.API_KEYS.GroupCoordinatorRequest);

    // Share coordinators require FindCoordinator v4+ with keyType=2
    if (coordMax >= 4) {
        buffer = self.protocol.write().FindCoordinatorRequestV4({
            correlationId: correlationId,
            clientId: self.options.clientId,
            apiVersion: Math.min(coordMax, 6),
            keyType: 2,
            coordinatorKeys: [groupId]
        }).result;
        responseName = 'FindCoordinatorResponseV4';
    } else if (coordMax >= 3) {
        buffer = self.protocol.write().FindCoordinatorRequestV3({
            correlationId: correlationId,
            clientId: self.options.clientId,
            key: groupId,
            coordinatorType: 2
        }).result;
        responseName = 'FindCoordinatorResponseV3';
    } else {
        return Promise.reject(new Error('Share groups require FindCoordinator v3+ (keyType=2)'));
    }

    lookup = self.shareCoordinators[groupId] = self._sendToAnyBroker(correlationId, buffer, function (responseBuffer) {
        var result = self.protocol.read(responseBuffer)[responseName]().result;
        var coord;
        if (result.coordinators) {
            coord = result.coordinators[0];
            if (coord.error) {
                throw coord.error;
            }
            return { coordinatorHost: coord.host, coordinatorPort: coord.port, coordinatorId: coord.nodeId };
        }
        if (result.error) {
            throw result.error;
        }
        return result;
    })
    .then(function (host) {
        var remapped, conn;
        if (self.finished) { // end() ran while the lookup was answered: open nothing now
            throw new errors.NoKafkaConnectionError(host.coordinatorHost + ':' + host.coordinatorPort, 'Client was ended');
        }
        remapped = self.checkBrokerRedirect(host.coordinatorHost, host.coordinatorPort);
        conn = self._createConnection(remapped.host, remapped.port);
        return self.apiVersionsRequest(conn).then(function () { return conn; });
    })
    .catch(function (err) {
        if (self.shareCoordinators[groupId] === lookup) { // not a newer lookup started after an invalidation
            delete self.shareCoordinators[groupId];
        }
        throw err;
    });

    return self.shareCoordinators[groupId];
};

Client.prototype.shareGroupHeartbeatRequest = function (groupId, memberId, memberEpoch, rackId, subscribedTopicNames) {
    var self = this;

    return self._findGroupCoordinator(groupId).then(function (connection) {
        var correlationId, buffer;

        if (connection.apiVersions && !connection.apiVersions[globals.API_KEYS.ShareGroupHeartbeatRequest]) {
            throw new Error('Broker ' + connection.server() + ' does not support ShareGroupHeartbeat'
                + ' (share groups require Kafka 4.0+ with KIP-932 enabled)');
        }

        correlationId = self.nextCorrelationId();
        buffer = self.protocol.write().ShareGroupHeartbeatRequestV1({
            correlationId: correlationId,
            clientId: self.options.clientId,
            groupId: groupId,
            memberId: memberId || '',
            memberEpoch: memberEpoch,
            rackId: rackId || null,
            subscribedTopicNames: subscribedTopicNames || null
        }).result;

        return connection.send(correlationId, buffer).then(function (responseBuffer) {
            var result = self.protocol.read(responseBuffer).ShareGroupHeartbeatResponseV1().result;
            if (result.error) {
                throw result.error;
            }
            return result;
        }).catch(self._coordinatorCatch(self.updateGroupCoordinator, groupId, connection));
    });
};

Client.prototype.shareFetchRequest = function (groupId, memberId, shareSessionEpoch, requests, forgottenTopics, acknowledgements) {
    var self = this;

    var leaders = Object.keys(requests);

    // sent on the metadata it has, in this turn, without waiting for a refresh in flight: its caller
    // (ShareConsumer._fetch) checks for end() right before calling this
    return new Promise(function (resolve) {
        resolve(Promise.all(leaders.map(function (leader) {
            var topics = requests[leader];
            var correlationId = self.nextCorrelationId();
            var conn, buffer, epoch;

            if (leader === '-1' || !self.brokerConnections[leader]) {
                return _notFetched(topics, errors.byName('LeaderNotAvailable'));
            }

            conn = self.brokerConnections[leader];

            // share sessions are per-broker: accept either a single epoch (number)
            // or a per-leader map { leaderId: epoch }
            epoch = (shareSessionEpoch !== null && typeof shareSessionEpoch === 'object')
                ? (shareSessionEpoch[leader] || 0)
                : shareSessionEpoch;

            buffer = self.protocol.write().ShareFetchRequestV1({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                shareSessionEpoch: epoch,
                maxWaitMs: self.options.maxWaitTime,
                minBytes: self.options.minBytes,
                maxBytes: self.options.maxBytes || 0x7fffffff,
                topics: topics.map(function (t) {
                    var acks = acknowledgements && acknowledgements[t.topicName];
                    var topicId = t.topicId || self.topicIds[t.topicName] || null; // the assignment's, if given
                    return {
                        topicId: topicId,
                        partitions: t.partitions.map(function (p) {
                            return {
                                partitionIndex: p.partition,
                                acknowledgementBatches: _acksForTopic(acks && acks[p.partition], topicId)
                            };
                        })
                    };
                }),
                forgottenTopicsData: forgottenTopics || []
            }).result;

            return conn.send(correlationId, buffer).then(function (responseBuffer) {
                var parsed = self.protocol.read(responseBuffer).ShareFetchResponseV1().result;
                // a top-level error (e.g. ShareSessionNotFound) means this broker rejected
                // the whole request, piggybacked acknowledgements included: report it on
                // each of its partitions, leaving the other brokers' results intact
                if (parsed.error) {
                    return _notFetched(topics, parsed.error);
                }
                // Resolve topicId back to topicName
                (parsed.responses || []).forEach(function (t) {
                    t.topicName = self.topicNames[t.topicId] || t.topicId;
                });
                return parsed.responses || [];
            })
            .catch(function (err) {
                if (err instanceof errors.NoKafkaConnectionError) {
                    return _notFetched(topics, err);
                }
                throw err;
            });
        })));
    })
    .then(function (results) {
        // Flatten results: array of topic arrays → flat array of {topic, partition, ...} items
        var flat = [], i, j, k, topicArr, t, p;
        for (i = 0; i < results.length; i++) {
            topicArr = results[i];
            if (!Array.isArray(topicArr)) { continue; }
            for (j = 0; j < topicArr.length; j++) {
                t = topicArr[j];
                for (k = 0; k < (t.partitions || []).length; k++) {
                    p = t.partitions[k];
                    flat.push({
                        topic: t.topicName,
                        topicId: t.topicId,
                        leader: leaders[i], // the broker that answered (its session)
                        notFetched: t.notFetched === true,
                        partition: p.partitionIndex !== undefined ? p.partitionIndex : p.partition, // fake errors use partition
                        error: p.error,
                        errorMessage: p.errorMessage,
                        acknowledgeError: p.acknowledgeError,
                        acknowledgeErrorMessage: p.acknowledgeErrorMessage,
                        currentLeader: p.currentLeader,
                        messageSet: p.messageSet || [],
                        acquiredRecords: p.acquiredRecords || []
                    });
                }
            }
        }
        return self._decompressShareFetchResults(flat);
    });
};

// Decompress RecordBatch entries in share fetch results (same logic as regular fetch)
Client.prototype._decompressShareFetchResults = function (results) {
    var self = this;
    return Promise.all(results.map(function (r) {
        var messageSet = r.messageSet, complete, legacyAcquired, corrupt;
        if (messageSet.length > 0 && messageSet[0].header && messageSet[0].recordsRaw) {
            // positions are broker-managed, so batches decode independently: an undecodable batch is
            // logged and skipped, the rest are still delivered. acquiredRecords keeps only what a
            // handler acking by range may accept: each run of consecutive decoded batches, with the
            // compaction gaps inside it (and before it, for the first run). That excludes a failed
            // batch's offsets without trusting its header, which may be the corrupt part, and a
            // truncated tail the reader dropped. The broker redelivers those, then archives them at
            // the delivery limit. A decoded batch's span is safe: the CRC covers lastOffsetDelta,
            // and delivered offsets come from the same baseOffset. That baseOffset is outside the
            // CRC (the broker assigns it) and trusted, as Java's ShareCompletedFetch trusts it (it
            // GAPs every acquired offset without a record): compaction leaves acquired offsets with
            // no record before and between batches, and unacknowledged each would hold its lock
            // until it timed out
            return Promise.all(messageSet.map(function (batch) {
                return self._decompressRecordBatches([batch]);
            })).then(function (converted) {
                var good = [], run = null, skipped = 0, firstError, i, h, acquired;
                for (i = 0; i < converted.length; i++) {
                    h = messageSet[i].header;
                    // the CRC is the writer's: a record outside its batch's span would make later
                    // records look delivered (dropped) or missing (GAP-acked). One Error per partition
                    if (!converted[i].error && _outsideBatch(converted[i].messageSet, h)) {
                        corrupt = corrupt || new Error('Record outside its batch\'s offset span');
                        converted[i] = { messageSet: [], error: corrupt };
                    }
                    if (converted[i].error) {
                        firstError = firstError || converted[i].error;
                        skipped++;
                        run = null;
                    } else if (run) {
                        run.lastOffset = Math.max(run.lastOffset, h.baseOffset + h.lastOffsetDelta);
                    } else {
                        run = { firstOffset: i === 0 ? -Infinity : h.baseOffset, lastOffset: h.baseOffset + h.lastOffsetDelta };
                        good.push(run);
                    }
                }
                if (skipped) {
                    self.error('Skipped', skipped, 'undecodable record batch(es) in', r.topic + ':' + r.partition, firstError);
                }
                acquired = _withinRanges(r.acquiredRecords || [], good);
                return Object.assign({}, r, {
                    // batches come back whole: deliver only the records acquired for this member,
                    // as Java's ShareCompletedFetch does (the rest belong to others, or are archived)
                    messageSet: _recordsInRanges(converted.map(function (c) { return c.messageSet; }).flat(), acquired),
                    acquiredRecords: acquired
                });
            });
        }
        // a legacy MessageSet (old segments on an upgraded cluster): compressed wrappers are expanded to
        // their records. As for RecordBatches, each run of entries that decoded is delivered and
        // acknowledgeable (a wrapper's offset is its last record's, so a run spans from after the
        // entry before it to its last entry); a failed or truncated entry's offsets are not, and are
        // redelivered
        complete = messageSet.filter(function (m) { return !m._partial; });
        return Promise.all(complete.map(function (m) {
            if (m.message.crcError) { // corrupt: not decoded, its offsets not gaps; one Error
                corrupt = corrupt || _legacyCrcError();
                return corrupt;
            }
            return m.message.attributes.codec === 0 ? m : self._decompressMessageSet(m.message, m.offset).catch(function (err) {
                return err instanceof Error ? err : new Error(String(err));
            });
        })).then(function (decoded) {
            var good = [], run = null, firstError, i;
            for (i = 0; i < decoded.length; i++) {
                if (decoded[i] instanceof Error) {
                    firstError = firstError || decoded[i];
                    run = null;
                } else if (run) {
                    run.lastOffset = complete[i].offset;
                } else {
                    // after a failed entry: from this entry's first record, not the failed one's offset (outside
                    // its CRC, so possibly corrupt: a wrong one would make unseen records gaps)
                    run = { firstOffset: i === 0 ? -Infinity : (Array.isArray(decoded[i]) ? decoded[i][0] : decoded[i]).offset, lastOffset: complete[i].offset };
                    good.push(run);
                }
            }
            if (firstError) {
                self.error('Skipped undecodable legacy message(s) in', r.topic + ':' + r.partition, firstError);
            }
            // with no run, nothing it acquired was seen: none of it can be acknowledged (as gaps, or by a handler)
            legacyAcquired = _withinRanges(r.acquiredRecords || [], good);
            return Object.assign({}, r, {
                messageSet: _recordsInRanges(decoded.filter(function (d) { return !(d instanceof Error); }).flat(), legacyAcquired),
                acquiredRecords: legacyAcquired
            });
        });
    }));
};

Client.prototype.shareAcknowledgeRequest = function (groupId, memberId, shareSessionEpoch, requests) {
    var self = this;

    // on the connections and topic IDs it has: its caller (ShareConsumer.end()) must not wait for a
    // metadata refresh stuck on another broker
    return Promise.resolve().then(function () {
        return Promise.all(Object.keys(requests).map(function (leader) {
            var topics = requests[leader];
            var correlationId = self.nextCorrelationId();
            var conn, buffer;

            // a broker's failure is reported on its partitions, or (a request that only closes the
            // session has none) as one result without a topic: not by rejecting the whole call, so
            // the other brokers' requests carry on
            function _failed(err) { // marked notAcked: the broker didn't take the request
                var failed = topics.map(function (t) {
                    return { topicName: t.topicName, partitions: t.partitions.map(function (p) {
                        return { partitionIndex: p.partitionIndex, error: err, notAcked: true };
                    }) };
                });
                return failed.length > 0 ? failed : [{ topicName: undefined, partitions: [{ partitionIndex: undefined, error: err, notAcked: true }] }];
            }

            if (leader === '-1' || !self.brokerConnections[leader]) {
                return _failed(errors.byName('LeaderNotAvailable'));
            }

            conn = self.brokerConnections[leader];

            buffer = self.protocol.write().ShareAcknowledgeRequestV1({
                correlationId: correlationId,
                clientId: self.options.clientId,
                groupId: groupId,
                memberId: memberId,
                shareSessionEpoch: shareSessionEpoch,
                topics: topics.map(function (t) {
                    var topicId = t.topicId || self.topicIds[t.topicName] || null; // the delivery's, if given
                    return {
                        topicId: topicId,
                        partitions: t.partitions.map(function (p) {
                            return { partitionIndex: p.partitionIndex, acknowledgementBatches: _acksForTopic(p.acknowledgementBatches, topicId) };
                        })
                    };
                })
            }).result;

            return conn.send(correlationId, buffer).then(function (responseBuffer) {
                var parsed = self.protocol.read(responseBuffer).ShareAcknowledgeResponseV1().result;
                if (parsed.error) {
                    return _failed(parsed.error);
                }
                // Resolve topicId back to topicName
                (parsed.responses || []).forEach(function (t) {
                    t.topicName = self.topicNames[t.topicId] || t.topicId;
                });
                return parsed.responses || [];
            }).catch(_failed); // a send or decode failure stays this broker's
        }));
    })
    .then(function (results) {
        // Flatten to [{topic, partition, error, currentLeader}]
        var flat = [], i, j, k, topicArr, t, p;
        for (i = 0; i < results.length; i++) {
            topicArr = results[i];
            if (!Array.isArray(topicArr)) { continue; }
            for (j = 0; j < topicArr.length; j++) {
                t = topicArr[j];
                for (k = 0; k < (t.partitions || []).length; k++) {
                    p = t.partitions[k];
                    flat.push({
                        topic: t.topicName,
                        partition: p.partitionIndex,
                        error: p.error,
                        notAcked: p.notAcked === true,
                        currentLeader: p.currentLeader
                    });
                }
            }
        }
        return flat;
    });
};

Client.prototype._negotiateVersion = function (connection, apiKey, clientMax) {
    var versions = connection.apiVersions;
    if (!versions || !versions[apiKey]) {
        return 0;
    }
    return Math.min(clientMax, versions[apiKey].max);
};

// KIP-516: request versions from firstIdVersion up address topics by ID, so every topic needs a known ID.
// Brokers below IBP 2.8 have no topic IDs (e.g. 3.x binary with IBP still pinned to 2.6), so fall back
// to the last version that addresses topics by name instead of sending a zero topic ID.
Client.prototype._capVersionForTopicIds = function (version, firstIdVersion, topics) {
    var self = this;

    if (version < firstIdVersion) {
        return version;
    }

    return topics.every(function (t) { return Boolean(self.topicIds[t.topicName]); }) ? version : firstIdVersion - 1;
};

// refused = a broker answered UnknownTopicId/InconsistentTopicId for this ID, so metadata doesn't cache it again
// for REFUSED_TOPIC_ID_MS (a lagging broker catches up; then topic-ID fetches resume).
// sentId = the ID that request sent: if metadata has cached another one since (topic recreated), keep that one
Client.prototype._forgetTopicId = function (topicName, refused, sentId) {
    var topicId = this.topicIds[topicName];

    if (sentId !== undefined && topicId !== sentId) {
        return;
    }
    if (topicId && refused) {
        this.refusedTopicIds[topicName] = { topicId: topicId, until: Date.now() + REFUSED_TOPIC_ID_MS };
    }
    if (topicId) {
        delete this.topicIds[topicName];
        delete this.topicNames[topicId];
    }
};

Client.prototype.validateId = function (id) {
    return id.search(/[?:,"]/) === -1;
};
