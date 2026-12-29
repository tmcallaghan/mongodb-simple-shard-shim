<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="images/logo-kit/readme-banner-1280x320.png">
    <source media="(prefers-color-scheme: light)" srcset="images/logo-kit/readme-banner-light-1280x320.png">
    <img src="images/logo-kit/readme-banner-1280x320.png" alt="mongodb-simple-shard-shim banner" width="100%">
  </picture>
</p>


# mongodb-simple-shard-shim

`shardshim` is a small sharding router for MongoDB and MongoDB-compatible
databases such as Amazon DocumentDB. Client applications connect to it
exactly as they would connect to `mongos`. It routes `find`, `aggregate`,
`insert`, `update` and `delete` operations to one of several **independent
replica sets** ("clusters"), selecting the cluster by **hashing a single
shard-key field**, combines `dbStats`, `collStats`, `$collStats`,
`listIndexes` and `$indexStats` over all of them, and creates and drops
indexes on all of them.

```
                         ┌───────────────┐   cluster 1 (replica set) ← also holds every unsharded collection
 app ──(MongoDB driver)──►   shardshim   ├── cluster 2 (replica set)
     mongodb://shim:27017│  "isdbgrid"   ├── cluster 3 (replica set)
                         └───────────────┘   ...
                     hash(shardKey) mod N picks the cluster
```

The design goal is **simple and predictable**. The topology is fixed. A
sharded collection has exactly one shard-key field. Every operation is routed
to one cluster or, for batched writes, split across clusters; `dbStats`,
and `collStats`, `$collStats`, `listIndexes`, `$indexStats`, `createIndexes`
and `dropIndexes` on sharded collections, are sent to every cluster and
combined. Anything the
shim cannot execute exactly is **rejected with a descriptive error** rather
than approximated. Each error names the limitation and links to the issue
that tracks it.

- [Quick start](#quick-start)
- [Configuration](#configuration)
- [What is supported](#what-is-supported)
- [How routing works](#how-routing-works)
- [Behaviour in detail](#behaviour-in-detail)
- [Using Amazon DocumentDB as the clusters](#using-amazon-documentdb-as-the-clusters)
- [Security](#security)
- [Testing](#testing)
- [Performance](#performance)
- [Project layout](#project-layout)
- [Roadmap](#roadmap)

## Quick start

Requirements: Go 1.25+.

```sh
make build                                    # builds bin/shardshim, bin/shimbench and bin/shimverify
cp shardshim.template.json shardshim.json     # then edit clusterEndpoints / sharded-collections
export MONGO_3S_USERNAME=myuser MONGO_3S_PASSWORD='my password'
./bin/shardshim -config shardshim.json
```

Then point any MongoDB driver at the shim, **without credentials**:

```sh
mongosh "mongodb://127.0.0.1:27017/"
```

```go
client, _ := mongo.Connect(options.Client().ApplyURI("mongodb://127.0.0.1:27017/"))
users := client.Database("app").Collection("users")       // sharded on userId
users.InsertOne(ctx, bson.D{{"userId", 42}, {"name", "Ada"}})
users.FindOne(ctx, bson.D{{"userId", 42}})
users.Aggregate(ctx, mongo.Pipeline{{{"$match", bson.D{{"userId", 42}}}}, {{"$group", bson.D{{"_id", "$name"}}}}})
```

`shardshim -version` prints the version. SIGINT/SIGTERM trigger a graceful
shutdown: the shim stops accepting connections, closes idle connections, and
lets in-flight requests finish for up to `shutdownTimeout`.

## Configuration

The configuration is a JSON file (`-config`, default `shardshim.json`). See
[`shardshim.template.json`](shardshim.template.json) for an example.

```json
{
  "clusterEndpoints": [
    { "shardName": "shard-1", "shardUri": "mongodb://cluster-1.example.com:27017/?replicaSet=rs0&retryWrites=false" },
    { "shardName": "shard-2", "shardUri": "mongodb://cluster-2.example.com:27017/?replicaSet=rs0&retryWrites=false" }
  ],
  "minConnections": 0,
  "maxConnections": 100,
  "sharded-collections": [
    { "collectionNamespace": "app.users", "shardKey": "userId" },
    { "collectionNamespace": "app.events", "shardKey": "_id" }
  ]
}
```

| Field | Required | Default | Meaning |
|---|---|---|---|
| `clusterEndpoints` | yes | | Ordered list of clusters, each `{ "shardName": "<name>", "shardUri": "<connection string>" }`. **The order and the count must never change** (see [Topology guard](#topology-guard)). The first entry is cluster 1 and also holds every unsharded collection. |
| `clusterEndpoints[].shardName` | yes | | A name you choose to identify the cluster in logs and errors. Must be unique. Renaming a cluster is safe; moving it to another position is not. |
| `clusterEndpoints[].shardUri` | yes | | The cluster connection string (`mongodb://` or `mongodb+srv://`), **without username or password**. Must be unique. Pool size options (`minPoolSize`, `maxPoolSize`) are overridden by `minConnections` and `maxConnections`, and a warning is logged at startup. |
| `minConnections` | yes | | Minimum size of the connection pool to **each** cluster (≥ 0). The shim keeps at least this many connections open per cluster. |
| `maxConnections` | yes | | Maximum size of the connection pool to **each** cluster (≥ 1, and ≥ `minConnections`). Requests wait for a free connection when the pool is full. With N clusters, the shim opens up to N × `maxConnections` backend connections. |
| `sharded-collections` | no | `[]` | List of `{ "collectionNamespace": "<db>.<collection>", "shardKey": "<field>" }`. `shardKey` is a single top-level field name (no dots, not starting with `$`). Namespaces that are not listed are unsharded and live on cluster 1. |
| `listen` | no | `127.0.0.1:27017` | Address clients connect to. |
| `maxClientConnections` | no | `10000` | Maximum concurrent client connections to the shim. Further connections are closed immediately. |
| `backendTimeout` | no | `"60s"` | Upper bound for the backend work of a single client command, across all clusters. Doesn't apply to `createIndexes` (see `indexBuildTimeout`). |
| `indexBuildTimeout` | no | `10800` | Upper bound, **in seconds** (a number, not a duration string; 3 hours by default, at most 2147483), for the backend work of a single `createIndexes` command, across all clusters. A `maxTimeMS` in the command replaces it (see [Timeouts](#timeouts)). |
| `connectTimeout` | no | `"30s"` | Upper bound for connecting to all clusters (and verifying the topology) at startup. |
| `shutdownTimeout` | no | `"30s"` | How long in-flight requests may run after a shutdown signal. |
| `verifyTopology` | no | `true` | Check and create the per-cluster topology markers at startup. |
| `logLevel` | no | `"info"` | `debug`, `info`, `warn` or `error`. `debug` logs every command. |
| `logFormat` | no | `"text"` | `text` or `json`. |

**Credentials.** The shim authenticates to every cluster with the username
and password in the environment variables **`MONGO_3S_USERNAME`** and
**`MONGO_3S_PASSWORD`**. They never appear in the file, and a connection
string that contains credentials is a configuration error. Set both
variables, or neither if the clusters don't require authentication. Other
authentication options (`authSource`, `authMechanism`) can go in the
connection strings.

**Connection pools.** Each cluster gets its own connection pool, sized by
`minConnections` and `maxConnections`. These two settings are the only way
to size the pools: if a `shardUri` also sets `minPoolSize` or `maxPoolSize`,
the shim logs a warning such as

```
level=WARN msg="configuration: shard shard-1: ignoring maxPoolSize=500 in shardUri; using minConnections=0 and maxConnections=100"
```

and uses the top-level values.

The configuration is strictly validated: unknown fields, malformed
namespaces, duplicate entries and similar mistakes are reported all at once
at startup.

## What is supported

| Operation | Sharded collection | Unsharded collection (cluster 1) |
|---|---|---|
| `insert` (one or many) | ✅ Every document must contain the shard key. Batches are split by cluster. Ordered batches must target a single cluster ([#6](../../issues/6)). | ✅ |
| `find` | ✅ The filter must be **exactly** `{key: v}` or `{key: {$eq: v}}`. projection, sort, skip, limit, hint and batchSize are all fine. The result must fit in the first batch ([#2](../../issues/2)). | ✅ Any filter. The result must fit in the first batch. |
| `update` / upsert / replace | ✅ `q` must be exactly the shard-key equality. The shard key must not change. Ordered batches must target a single cluster ([#7](../../issues/7)). | ✅ |
| `delete` | ✅ `q` must be exactly the shard-key equality. Ordered batches must target a single cluster ([#7](../../issues/7)). | ✅ |
| `aggregate` (and so `countDocuments`) | ✅ The pipeline must **start with** `{$match: {key: v}}` or `{$match: {key: {$eq: v}}}`, exactly the `find` rule. Any later stages are fine, except those that read or write other collections. The result must fit in the first batch ([#2](../../issues/2)). See [Aggregations](#aggregations). | ✅ Any pipeline, except stages that read or write other collections. The result must fit in the first batch. |
| `dbStats` (database statistics) | ✅ Sent to every cluster and combined into one reply, with a `shardedCollections` count. See [Database statistics](#database-statistics-dbstats). | |
| `collStats`, `$collStats` (collection statistics) | ✅ Sent to every cluster: the reply holds the statistics of the whole collection and, under `shards`, every cluster's own. `$collStats` must be the only stage. See [Collection statistics](#collection-statistics-collstats-and-collstats). | ✅ Cluster 1's reply (`collStats` adds `sharded: false`). Any pipeline. |
| `listIndexes`, `$indexStats` (and so the drivers' `listIndexes()` / `Indexes().List()`) | ✅ Sent to every cluster. `listIndexes` returns one specification per index, unchanged, plus every cluster's own list under `shards` and the indexes that differ between clusters in `inconsistentIndexes`; `$indexStats` returns one document per index, with every cluster's own under `shards`, and must be the only stage. See [Index lists and statistics](#index-lists-and-statistics-listindexes-and-indexstats). | ✅ Cluster 1's reply. The result must fit in the first batch. `$indexStats` on a view whose source is sharded is rejected. |
| `hello` / `isMaster`, `ping`, `buildInfo`, `whatsmyuri`, `endSessions` | answered by the shim | |
| Shard-key equality plus other predicates | ❌ in `find` [#4](../../issues/4), in a leading `$match` [#5](../../issues/5) | n/a |
| `$lookup`, `$graphLookup`, `$unionWith`, `$out`, `$merge`, change streams | ❌ They read or write other collections, which may be sharded or on another cluster. | ❌ |
| `getMore`, `killCursors` | ❌ [#2](../../issues/2) | ❌ |
| `createIndexes`, `dropIndexes` (and so the drivers' `createIndex()` / `Indexes().CreateOne()`, `dropIndex()` / `Indexes().DropOne()` and the like) | ✅ Sent to every cluster; succeeds only if it succeeds on every cluster. Unique indexes must include the shard key, and index collations are rejected. See [Creating and dropping indexes](#creating-and-dropping-indexes-createindexes-and-dropindexes). | ✅ Cluster 1's reply. |
| Transactions, sessions, retryable writes | ❌ A transaction spanning clusters would need two-phase commit. | ❌ |
| Client authentication | ❌ [#1](../../issues/1) | ❌ |
| Anything else (`count`, `distinct`, `findAndModify`, `drop`, `listCollections`, …) | ❌ `CommandNotFound` | ❌ |
| Resharding / changing the topology | ❌ Not supported, by design. | |

## How routing works

For a sharded collection, the shard-key value is converted to a canonical
byte string. The canonical form is chosen so that values the server treats as
equal in an equality match produce identical bytes:

| BSON type | Canonical bytes |
|---|---|
| int32, int64, double with an integral value (including `-0.0`) | `'N'` + the value as a big-endian int64. So `5`, `NumberLong(5)` and `5.0` all route identically, because they match each other. |
| other doubles | `'D'` + IEEE-754 bits. Every NaN uses one bit pattern. |
| string | `'S'` + the UTF-8 bytes |
| objectId | `'O'` + its 12 bytes |
| bool | `'B'` + `0x00`/`0x01` |
| date | `'T'` + big-endian int64 milliseconds |
| timestamp | `'Z'` + big-endian uint32 t, then uint32 i |
| binData | `'X'` + subtype + bytes |

The cluster is

```
index = SplitMix64Finalizer(FNV-1a-64(canonical)) mod len(clusterEndpoints)
```

where the finalizer is `x ^= x>>30; x *= 0xbf58476d1ce4e5b9; x ^= x>>27; x *= 0x94d049bb133111eb; x ^= x>>31`.
The algorithm is pinned by tests (`internal/shardkey/pins_test.go`), which
were cross-checked against an independent implementation, so external tools
can compute where a document lives.

The following types are **rejected** as shard-key values, both on insert and
in filters, because their equality semantics are not a simple byte
comparison: `null` (it also matches missing fields), arrays (they match any
element), embedded documents, regular expressions (pattern matches),
decimal128, minKey/maxKey, symbol, JavaScript and undefined.

Collation is rejected on sharded collections: a case-insensitive collation
could make `{userId: "ABC"}` match `"abc"`, which lives on another cluster.
For the same reason, **don't create sharded collections with a default
collation** directly on the clusters. The shim can't see a collection's
default collation, and assumes binary string comparison.

## Behaviour in detail

### Handshake

`hello` / `isMaster` are answered the way mongos answers them (`msg:
"isdbgrid"`, `maxBsonObjectSize` 16 MiB, `maxMessageSizeBytes` 48 MB,
`maxWriteBatchSize` 100,000, `maxWireVersion` 21). Drivers therefore treat the
shim as a router and don't try to discover replica set members. The legacy
`OP_QUERY` handshake that drivers send first is supported: `hello`,
`isMaster` and `buildInfo` are accepted as `OP_QUERY` on `<db>.$cmd`. Older
drivers, such as the MongoDB Java driver 3.x bundled with YCSB 0.17.0, send
`buildInfo` this way while connecting, and give up on a server that rejects
it. (mongod 5.1+ rejects it, so those drivers can't connect to current
MongoDB servers; MongoDB 5.0 and earlier, and Amazon DocumentDB, accept it.) Every other
`OP_QUERY` command fails with code 352. All other traffic
uses `OP_MSG`, including document sequences, `moreToCome` (unacknowledged
writes) and CRC-32C checksums. Wire compression is not advertised, so
drivers don't use it. Don't enable `compressors` or `loadBalanced` in the
client connection string.

Every document received from a client is fully validated, recursively,
before it is interpreted. Malformed messages get a `FailedToParse` reply, or
no reply if they set `moreToCome`, and protocol violations close only the
offending connection.

### Duplicated fields

A `find`, `aggregate`, `insert`, `update`, `delete`, `dbStats`, `collStats`,
`listIndexes`, `createIndexes` or `dropIndexes` command that contains a
top-level field twice, such as a second `filter` or
`updates`, is rejected, and so is an update or delete statement with a field
twice, such as a second `q`. MongoDB rejects these too, and the shim returns
MongoDB's exact error (`IDLDuplicateField`, 40413). Amazon DocumentDB accepts
them and uses the last copy of the field, or for a second operations array
runs both. The shim checks the first copy, so without this rule a command
could run with a filter or statements that were never checked
([#15](../../issues/15)). For the same reason, a document inserted into a
sharded collection, or a replacement document, must contain the shard-key
field exactly once. MongoDB stores both fields and matches the first value,
but DocumentDB keeps only the last, so the document would land on the wrong
cluster. Duplicated fields other than the shard key are left to the server,
except in a `$collStats` stage on a sharded collection, whose options the
shim reads (see [Collection statistics](#collection-statistics-collstats-and-collstats)),
and in an index specification of `createIndexes` on a sharded collection
(see [Creating and dropping indexes](#creating-and-dropping-indexes-createindexes-and-dropindexes)).
Unlike the other commands, MongoDB accepts a duplicated top-level field in
`createIndexes` and `dropIndexes`, and in an index specification, and uses
the last copy; the shim rejects them anyway, with the same error, because it
reads the first copy (the indexes, `maxTimeMS`, `index`).

### Sessions, transactions and retryable writes

The shim deliberately **does not advertise `logicalSessionTimeoutMinutes`**.
As a result, compliant drivers attach no sessions, and so no retryable writes
and no transactions. With the Go driver, for example, `WithTransaction` fails
with "current topology does not support sessions". Commands that
nevertheless carry `lsid`, `txnNumber`, `startTransaction` or `autocommit`,
and the `commitTransaction`/`abortTransaction` commands, are rejected before
anything reaches a cluster. The shim never retries a write by itself: the
driver's `RunCommand` sends each command at most once.

### Writes

- **Splitting.** The documents (or update/delete statements) of a batch are
  grouped by target cluster, keeping their relative order, and the groups are
  sent to the clusters **in parallel**.
- **Ordered vs unordered.** `ordered: true` (the driver default) is accepted
  when the whole batch targets **one cluster**, and is forwarded as ordered.
  An ordered batch that spans clusters is rejected without writing anything,
  because ordered semantics across clusters would need sequential execution
  ([#6](../../issues/6), [#7](../../issues/7)). Use `ordered: false`
  (`SetOrdered(false)` / `ordered=False`) for multi-cluster batches.
- **Combined replies.** Replies from several clusters are merged into one
  reply. `n`, `nModified` and `upserted` are summed or concatenated, and every
  `writeErrors[].index` and `upserted[].index` is remapped to the position in
  the client's original batch. If a cluster fails as a whole (an `{ok: 0}`
  reply or a network error), mongos-style write errors are reported: one per
  affected operation for unordered batches, or for the first operation of
  the failed chunk for ordered ones. Each carries the cluster's error code
  and an `errmsg` prefixed with the cluster name. Several write-concern errors
  are combined into a single `writeConcernError`.
- **Size limits.** The commands sent to a cluster are split into chunks of at
  most 16 MiB, so clients can send the full 48 MB message size. Ordered
  single-cluster batches are sent chunk by chunk and stop at the first error.
- **Pre-flight validation.** Every operation is validated before anything is
  sent. If any document lacks the shard key, or any statement filters on
  something other than the shard key, the whole command is rejected and
  nothing is written.
- **Shard key required.** Documents inserted into a sharded collection must
  contain the shard key. If the shard key is `_id` and a document has none, the
  shim generates an ObjectId (as mongod would) before routing it.
- **Shard key immutable.** Updates that could change the shard key are
  rejected with `ImmutableField` (66). That covers any operator touching the
  field (`$set` to a different value, `$unset`, `$inc`, `$rename` to or from
  it, `$push`, …), replacement documents with a different value or without
  the field, and pipeline-style updates, which can't be verified. `$set` or
  `$setOnInsert` to the *same* value is allowed. Replacements may omit `_id`
  when `_id` is the shard key, because replacements preserve `_id`.
- **Upserts** work. The server builds the new document from the shard-key
  equality in `q`, so it lands on the right cluster.
- Write concern, `bypassDocumentValidation`, `comment`, `let`, `hint`,
  `arrayFilters` and similar options are forwarded unchanged.

### Reads

`find` is forwarded to a single cluster with its `$readPreference` (mode,
tag sets, maxStalenessSeconds), `readConcern`, `maxTimeMS` and options.
Cursors are not supported in v1 ([#2](../../issues/2)). The first batch holds
101 documents by default and at most 16 MiB. If it is exactly full, the shim
checks with a one-document `getMore` whether anything follows, and accepts
the result when nothing does. If more results exist, the shim **kills the
cursor on that cluster** and returns a descriptive `NotImplemented` error.
Set `batchSize` (and `limit`) to at least the expected result size.
`findOne` always works.

### Aggregations

An `aggregate` on a sharded collection is routed by its **first stage**,
which must be a `$match` that is **exactly** an equality on the shard key,
the same rule as a `find` filter: `{$match: {userId: 42}}` or `{$match:
{userId: {$eq: 42}}}`. Every document with that shard-key value lives on one
cluster, so the shim sends the **whole pipeline unchanged** to that cluster.
The result is exactly what the pipeline returns when it runs directly on
that cluster. The stages after the `$match` are unrestricted: `$group`,
`$sort`, `$project`, `$unwind`, `$facet`, `$bucket`, `$count`, `$sample`,
a second `$match` on any field, and so on. A stage may even change the
shard-key field in its output. The driver helper `countDocuments({userId:
42})` sends exactly such a pipeline, so it works too.

```js
db.users.aggregate([
  { $match: { userId: 42 } },               // routes to the cluster that owns userId 42
  { $group: { _id: "$status", n: { $sum: 1 } } },
  { $sort: { n: -1 } }
])
```

On a sharded collection, these are rejected before anything is sent:

- an empty pipeline, or a first stage other than `$match` (`ShardKeyNotFound`,
  61). A `$match` on the shard key that is not the first stage doesn't count;
- a leading `$match` with anything besides the shard-key equality, for
  example `{userId: 42, status: "active"}` or `$and` (`NotImplemented`,
  [#5](../../issues/5)), a non-equality operator such as `$in` or `$gte`, or
  an unsupported key type such as `null` (see [How routing works](#how-routing-works));
- `collation`, for the reason given in [How routing works](#how-routing-works);
- `$planCacheStats`, `$listCatalog` and `$listSearchIndexes`, which would
  describe only one cluster's part of the collection. The server already
  accepts them only as the first stage;
- `$collStats` and `$indexStats` anywhere but as the only stage of the
  pipeline. Alone, they run on every cluster and return the statistics of
  the whole collection (see [Collection statistics](#collection-statistics-collstats-and-collstats)
  and [Index lists and statistics](#index-lists-and-statistics-listindexes-and-indexstats)).

An aggregate on an **unsharded** collection may use any pipeline, and runs on
cluster 1, which holds the whole collection, except `$indexStats` on a view
whose source collection is sharded (see [Index lists and
statistics](#index-lists-and-statistics-listindexes-and-indexstats)).

On every collection, these are rejected wherever they appear, including
inside `$facet` sub-pipelines. The error names the stage and its position,
for example `the $lookup stage (pipeline[1].$facet.joined[0])`:

| Stage | Why |
|---|---|
| `$lookup`, `$graphLookup`, `$unionWith` | They read another collection, which may be sharded, or unsharded on another cluster than the one running the pipeline. |
| `$out`, `$merge` | They write to another collection, and the shim can't route those writes. |
| `$changeStream`, `$changeStreamSplitLargeEvent` (and so `watch()`) | Change streams need cursors that stay open ([#2](../../issues/2)), and would see the changes on one cluster only. |
| `$listSessions` | It would list one cluster's sessions only. |

Also rejected: `explain: true` (run explain directly on the cluster that owns
the key), database-level aggregations (`{aggregate: 1}`, used by
`$currentOp`, `$listLocalSessions` and `$documents`), and, like every
routed command, an aggregate that contains a top-level field such as
`pipeline` twice (see [Duplicated fields](#duplicated-fields)).

The [cursor limits of `find`](#reads) apply: the result must fit in the
first batch (101 documents by default, at most 16 MiB). Raise
`cursor.batchSize` (`SetBatchSize` / `batchSize` in the drivers) or reduce
the result in the pipeline, for example with `$limit` or `$group`. A
`cursor.batchSize` of 0 asks for an empty first batch, so it fails unless
the result is empty. `$readPreference`, `readConcern`, `maxTimeMS`, `hint`,
`comment`, `let`, `allowDiskUse` and the other options are forwarded
unchanged.

### Database statistics (dbStats)

`dbStats` (also spelled `dbstats`, as MongoDB accepts) is sent to **every
cluster in parallel**, and the replies are combined into one reply with the
fields the clusters return, in cluster 1's order. One field is added right
after `collections`:

- **`shardedCollections`**: the number of the database's collections listed
  in `sharded-collections`, whether or not they exist on any cluster yet. It
  has the type of `collections` (int64 on MongoDB, int32 on DocumentDB).

The fields are combined as follows:

| Field | Value |
|---|---|
| `collections` | Each sharded collection counts **once**: the sum of the clusters' `collections`, minus every cluster's copy of a sharded collection (found with `listCollections`), plus `shardedCollections`. A configured sharded collection that doesn't exist yet therefore counts too, and an empty database with sharded collections reports `collections` = `shardedCollections`. Unsharded collections count as the clusters report them, so MongoDB's `system.views` counts when the database has views. |
| `views`, `objects`, `indexes` | the sum over all clusters. `indexes` counts every cluster's copy of a sharded collection's indexes. |
| `dataSize`, `storageSize`, `freeStorageSize`, `indexSize`, `indexFreeStorageSize`, `totalSize`, `totalFreeStorageSize`, `fsUsedSize`, `fsTotalSize`, and DocumentDB's `fileSize` | the sum over all clusters, divided by `scale`. Every cluster has its own file system, so the `fs*` sizes are summed too. |
| `avgObjSize` | `dataSize / objects` of the sums (0 without objects), never scaled |
| `scaleFactor` | the scale |
| `db`, `ok` | as cluster 1 returns them |

Fields are present only if the clusters return them: over MongoDB the reply
has MongoDB's fields, and over DocumentDB DocumentDB's (`fileSize`, but no
`dataSize`, `avgObjSize`, `scaleFactor` or `fs*`). `freeStorage: 1` adds the
free-storage fields on MongoDB, and is ignored by DocumentDB. Counts keep
the clusters' integer types, and an int32 sum that overflows becomes an
int64. Fields that have no roll-up rule, such as `$clusterTime` and
`operationTime`, are left out, as mongos does. There is no per-cluster
breakdown: run `dbStats` directly on a cluster for its own figures.

**Scaling.** The clusters return unscaled values (the shim sends them `scale:
1`), and the sums are divided by the client's `scale` once, exactly as one
server divides its own totals. So `dataSize` and `avgObjSize` equal those of
one unsharded server holding the same documents. A fractional double scale
is truncated (`2.5` means 2), as both MongoDB and DocumentDB do. The shim
rejects (`NotImplemented`) the scales that the servers convert differently:
fractional decimals, which MongoDB rounds and DocumentDB truncates, and
scales of 2<sup>63</sup> or more, which DocumentDB caps or rejects, and
which MongoDB caps on ARM processors but turns into a negative scale on
x86-64. Use an integer from 1 to 2<sup>63</sup>−1. A scale below 1, NaN, a non-number or `null` (which MongoDB ignores and
DocumentDB rejects) is forwarded unchanged, so the clusters report their own
error.

**Errors.** If cluster 1 rejects the command, for example `scale: 0` or an
unknown field, its error is relayed unchanged, exactly as one server would
reply. If another cluster fails, or a cluster can't be reached, the command
fails with that cluster's error, prefixed with the cluster name. As for the
other commands, the reserved `shardshim_meta` database, database names that
differ only in case from one holding sharded collections, and a field given
twice (such as two `scale`s, which DocumentDB would accept, using the last)
are rejected before anything is sent.

`dbStats` and `listCollections` run at the same time, so a collection
created or dropped during the command may be counted inconsistently. With a
`$readPreference` other than `primary`, the two commands may also be served
by different members of the same cluster, at different points of
replication, so a sharded collection created shortly before can be missing
from one of them and `collections` can be off by one. Sharded
collections are assumed to be ordinary collections, not views or time-series
collections.

### Collection statistics (collStats and $collStats)

On an **unsharded** collection, `collStats` (also spelled `collstats`, as
MongoDB accepts; DocumentDB rejects that spelling) and any pipeline with `$collStats` run on cluster 1, which
holds the whole collection, and cluster 1's reply is relayed unchanged.
`collStats` adds `sharded: false` before `ok`, as mongos does.

On a **sharded** collection, both run on **every cluster in parallel**. The
shim asks the clusters for unscaled values, and returns the statistics of
the whole collection, rolled up from the clusters' as described below, and
every cluster's own statistics, by cluster name:

- **`collStats`**: the rolled-up fields, then `sharded: true`, then
  `shards: {<cluster>: <that cluster's reply>}`, then `ok`. The entries
  are the clusters' replies without `ok` and the fields that describe the
  server (`$clusterTime`, `operationTime`, ...), the shape mongos uses.
- **`$collStats`** returns a **single document**: `ns`, `host` (the shim's
  host and port) and `localTime` (the shim's time), the rolled-up sections
  that the stage asks for (`storageStats`, `count`, `latencyStats`,
  `queryExecStats`), and `shards: {<cluster>: <that cluster's $collStats
  document>}`. mongos returns one document per shard instead, but tools
  such as Compass add up every document they receive, so returning the
  per-cluster documents next to a rolled-up one would double their totals.
  `$collStats` must be the **only stage** of the pipeline: anything after
  it is rejected (`NotImplemented`), because the shim would have to run
  those stages itself. Run them in the application, on the returned
  document.

**Scaling.** MongoDB truncates scaled sizes to integers (`size` 24400 with
`scale: 1024` is `23`), and DocumentDB divides exactly (27200 is
`26.5625`). Summing values that the clusters already scaled would lose
precision on MongoDB, so the clusters are sent `scale: 1` and the shim
scales the totals and each cluster's entry itself, the way that cluster
does: integers are divided and truncated, and take the smallest integer
type that holds them (int32, or int64 above 2<sup>31</sup>−1, as MongoDB
reports its sizes), doubles are divided exactly, and DocumentDB's
`$collStats` `totalSize` is the sum of the scaled `storageSize` and
`totalIndexSize`, as DocumentDB computes it. Each entry under `shards` is
therefore what the cluster itself returns for the client's scale.
`scaleFactor` is the scale, and is reported only where the clusters report
it (MongoDB's `collStats` and both servers' `$collStats`). The sizes are
`size`, `storageSize`, `freeStorageSize`, `totalIndexSize`, `totalSize`,
the `indexSizes` and DocumentDB's `storageSizeStats`, and, in the entries
only, MongoDB's `maxSize` of capped collections. A fractional double scale
is truncated, as both servers do. As for `dbStats`, the shim rejects
(`NotImplemented`) the scales that the servers convert differently:
fractional decimals, and scales above 2<sup>31</sup>−1, which MongoDB caps
at 2<sup>31</sup>−1 for these commands while DocumentDB divides by them
(and, in `$collStats`, reports a wrapped `scaleFactor`). In `$collStats`,
`storageStats.scale` can't be a decimal at all, because DocumentDB rejects
every decimal there. A scale that both servers reject (below 1, NaN, not a
number) and `null` are forwarded unchanged.

**Roll-up rules.** A field is rolled up only if it has a rule; fields
without one are left out of the rolled-up part, as mongos does, and are
still in every cluster's entry. Fields keep the clusters' types: an int32
sum that overflows becomes an int64, and an int64 sum that overflows a
double.

| Fields | Rolled-up value |
|---|---|
| `count`, `numOrphanDocs`, DocumentDB's `collScans`, `idxScans`, `opCounter.*`, `gcRuntimeStats.numRuns`, `cacheStats.*Blks*`, `compression.compressor_stats.{input_bytes, output_bytes, compression_operations}`, `unusedStorageSize.unusedBytes` and `unusedStorageSize.storageSegmentBase.unusedBytes`, `documentFragmentStats.storageSegmentBase.*Count` and `*Bytes`; `$collStats`'s `count`, `latencyStats.<category>.{latency, ops, queryableEncryptionLatencyMicros}`, `queryExecStats.collectionScans.*`, `queryExecStats.idxScans` and `queryExecStats.opCounter.*` | the sum over the clusters that report the field |
| `size`, `storageSize`, `freeStorageSize`, `totalIndexSize`, `totalSize`, `indexSizes.<index>` (per index name), `storageSizeStats.*` | the unscaled sum, scaled (see above) |
| `avgObjSize` | `size / count` of the unscaled sums, never scaled: truncated for MongoDB's integer, exact for DocumentDB's double; 0 without documents |
| `nindexes` | the number of distinct index names in the clusters' `indexSizes` |
| `capped` | `true` only if every cluster that reports it says `true` |
| `cacheStats.collHitRatio`, `idxHitRatio` | 100 × hits / (hits + reads) of the sums, or 0 |
| `compression.compressor_stats.compression_ratio` | `input_bytes / output_bytes` of the sums, or 1 without output, as DocumentDB reports it |
| `unusedStorageSize.unusedPercent` | 100 × `unusedBytes` / `storageSize` of the sums, or 0 |
| `documentFragmentStats.storageSegmentBase.deadDocFragmentsPercent` | 100 × dead / total fragments of the sums, or 0 |
| `latencyStats.<category>.histogram` | the clusters' histograms merged: counts summed per `micros` bucket, in ascending `micros` |
| `ns`, `lastReset` (also in `queryExecStats`), `compression.{enable, threshold, algorithm, usingDictionary}`, `MVCCIdStats.*`, `documentFragmentStats.combinedStatsAvailability` and `storageSegmentBase.statsAvailability` | the value, if every cluster that reports the enclosing document reports the same; otherwise only in the entries. DocumentDB's `lastReset` is the time of the call, so it is practically always left out. |
| `scaleFactor` | the scale |
| `wiredTiger`, `indexDetails`, `indexBuilds`, `max`, `maxSize`, `unusedStorageSize.storageSegmentBase.unusedPercent`, and anything else | only in the entries |

The ratios are computed exactly from the sums. DocumentDB rounds its own
to a few decimals (and its `storageSegmentBase.unusedPercent` follows a
rule that the other fields don't reveal, which is why it isn't rolled up),
so a ratio rolled up from a single cluster can differ from that cluster's
in the last digits. The rolled-up fields are in the order of the cluster
reply with the most fields, with fields that only other clusters return
after the fields they follow there. MongoDB's `$collStats` document
contains `ns` twice when it reports `latencyStats` (once before
`latencyStats`); the rolled-up document contains `ns` once, at the start,
and the entries are left as the clusters return them, with `ns` twice.

**Clusters without the collection.** A sharded collection exists only on
the clusters that a document was ever routed to. A cluster without it
contributes nothing and doesn't fail the command: DocumentDB's `collStats`
reports `Collection not found` (code 10) and its `$collStats` returns no
document, and the cluster's entry is an empty document; MongoDB's
`collStats` reports zeros, which are its entry, and its `$collStats` with
`storageStats`, `count` or `queryExecStats` fails with `NamespaceNotFound`
(26), and the entry is an empty document (such a cluster's `latencyStats`
aren't counted either). If every cluster reports that the collection
doesn't exist, the reply is cluster 1's, exactly as one server would reply:
an error or an empty result. (MongoDB's `collStats` reports zeros instead,
which are rolled up as usual.)

**Errors.** As for `dbStats`, if cluster 1 rejects the command (an invalid
option or scale, a view, DocumentDB's lack of `latencyStats`), its error is
relayed unchanged; an error from another cluster, or a cluster that can't
be reached, fails the command with that cluster's error prefixed with the
cluster name. The reserved `shardshim_meta` database, database names that
differ only in case from one holding sharded collections, and a field
given twice are rejected before anything is sent: a top-level field of
`collStats`, and on sharded collections a field of the `$collStats`
specification or of its `storageStats`, `latencyStats`, `count` or
`queryExecStats` document, with MongoDB's `IDLDuplicateField` error
(DocumentDB would use one of the copies). Sharded collections are assumed
to be collections that exist on every cluster under the same name, not
views; capped collections can't be sharded in MongoDB, so `max` and
`maxSize` aren't rolled up.

The clusters are read at about the same time, not at one instant, and
statistics such as cache counters and latencies change with every
command, including the statistics commands themselves.

### Index lists and statistics (listIndexes and $indexStats)

On an **unsharded** collection, `listIndexes` and any pipeline that starts
with `$indexStats` run on cluster 1, and cluster 1's reply is relayed
unchanged (for `listIndexes` including DocumentDB's `waitedMS` and its
cursor `ns`). As for `find`, the result must fit in the first batch: if
cluster 1 keeps a cursor open, because `cursor.batchSize` is smaller than
the number of indexes, the shim kills that cursor and fails with
`NotImplemented`. `listIndexes` given a collection UUID instead of a name
(MongoDB accepts `{listIndexes: <UUID>}`) is rejected with `NotImplemented`:
UUIDs are per cluster, so the shim can't tell which collection one names,
and cluster 1 alone would list only its own indexes of a sharded collection.
`listIndexes` on a view fails with the server's error
(166), and `$indexStats` on a view returns the statistics of the view's
source collection, as on one server (both servers reject it on a view with
a non-empty pipeline). But on a view whose source collection is sharded,
directly or through other views, `$indexStats` is rejected
(`NotImplemented`): views live on cluster 1, which holds only part of the
collection, so the statistics would describe that part only. Run
`$indexStats` on the collection itself. To find out, the shim looks the
namespace up with `listCollections` on cluster 1, and then each view's
source in turn, before it runs an `$indexStats` on an unsharded namespace
in a database that holds sharded collections; in other databases no view
can be defined on a sharded collection.

On a **sharded** collection, both run on **every cluster in parallel**.
The clusters can disagree, because indexes may have been created directly on
some clusters, or a `createIndexes` or `dropIndexes` may have failed on some
of them, and the reply shows where:

- **`listIndexes`** replies with
  `{cursor: {id: 0, ns, firstBatch: [...]}, shards: {<cluster>: [...]}, inconsistentIndexes: [...], ok}`.
  - `cursor.firstBatch` holds **one entry per index name**: the entry of
    the first cluster that has the index, **exactly as the cluster returns
    it**, in cluster 1's order, followed by the indexes that only later
    clusters have. Nothing is added to the entries, so the drivers'
    `listIndexes()` / `Indexes().List()` helpers return what a single
    server would, and tools that copy the specifications verbatim
    (mongodump) get valid `createIndexes` input.
  - `shards` holds every cluster's own entries, and `inconsistentIndexes`
    names, in the same order, the indexes that a cluster lacks or lists
    with a different entry (any difference: a field, a value, a type or
    the field order). A cluster on which the collection doesn't exist has
    no indexes, so then every index is inconsistent until the collection
    and its indexes are created there. The list is empty when every
    cluster has the same indexes. The drivers ignore these two fields;
    `runCommand({listIndexes: ...})` shows them.
  - The `cursor` document has the fields of the first cluster on which the
    collection exists, in its order, with that cluster's `ns`:
    `<db>.<collection>` on MongoDB and `<db>.$cmd.listIndexes.<collection>`
    on DocumentDB. `id` is 0: every entry is in the first batch, whatever
    the client's `cursor.batchSize` (a collection has at most 64 indexes).
  - Other options (`includeIndexBuildInfo`, `includeBuildUUIDs`, `comment`,
    `maxTimeMS`, ...) are forwarded to every cluster, and the entries keep
    the shape the clusters give them: MongoDB returns `{spec: {...}}`
    entries with `includeIndexBuildInfo`, which DocumentDB ignores.
    DocumentDB's `waitedMS` has no roll-up rule and is left out.
- **`$indexStats`** returns **one document per index name**: the
  rolled-up fields, then `shards: {<cluster>: <that cluster's $indexStats
  document for the index>}`, which holds only the clusters that have the
  index. mongos returns one document per index *per shard* instead, but
  tools such as Compass add up `accesses.ops` over every document they
  receive, so returning the per-cluster documents next to a rolled-up one
  would double their counts. The documents are in the order of cluster
  1's, followed by the indexes that only later clusters have; neither
  server returns them in a defined order. `$indexStats` must be the **only
  stage** of the pipeline: anything after it is rejected
  (`NotImplemented`), because the shim would have to run those stages
  itself. An `$indexStats` elsewhere in a pipeline on a sharded collection
  is rejected (`NotImplemented`) before anything is sent; the servers
  accept it only as the first stage anyway. As for `$collStats`, the
  clusters are read at about the same time, not at one instant.

| `$indexStats` field | Rolled-up value |
|---|---|
| `name` | the index name |
| `key`, and MongoDB's `spec` | the first cluster's that has the index, unchanged, with its types (DocumentDB's `key` values are doubles). If the clusters' indexes differ, `listIndexes` reports the index in `inconsistentIndexes` |
| `host` | the shim's host and port |
| `accesses.ops`, `accesses.docsRead`, `size`, `cacheStats.blksRead`, `cacheStats.blksHit`, `unusedStorageSize.unusedSizeBytes` | the sum over the clusters that report the field, with its type (int64 counters; DocumentDB's `unusedSizeBytes` is a double) |
| `accesses.since` | the earliest `since` of the clusters |
| `cacheStats.hitRatio` | 100 × `blksHit` / (`blksHit` + `blksRead`) of the sums, or 0, in DocumentDB's percent units |
| `unusedStorageSize.unusedSizePercent` | 100 × `unusedSizeBytes` / `size` of the sums, or 0 |
| a section that every cluster omits (DocumentDB's `unusedStorageSize` for text indexes) | omitted |
| anything else (such as MongoDB's `building` while an index is built) | only in the entries |

The ratios are computed exactly from the sums. DocumentDB rounds its own
up (`hitRatio` to 4 decimals, `unusedSizePercent` to 2), so a ratio rolled
up from a single cluster can differ from that cluster's in the last
digits. The rolled-up fields are in the order of the cluster document with
the most fields, as for `$collStats`.

**Batch size.** On sharded collections, the shim drops `cursor.batchSize`
from the commands it sends to the clusters, so that every cluster returns
all of its indexes in the first batch. That is only done for the values
that MongoDB and DocumentDB both accept: numbers that truncate to an
integer from 0 to 2147483647, larger doubles and NaN. Values that both
reject (negative numbers, non-numbers) are forwarded, so the clusters
report their error. Values that they treat differently are rejected
(`NotImplemented`): `null`, which DocumentDB rejects, int64 and decimal
values above 2147483647, which DocumentDB wraps into an int32, and decimal
NaN and Infinity, which DocumentDB rejects.

**Clusters without the collection.** A sharded collection exists only on
the clusters that a document was ever routed to (or where it was created).
On a cluster without it, MongoDB's `listIndexes` fails with
`NamespaceNotFound` (26) and DocumentDB's returns an empty list; the
cluster's entry under `shards` is an empty array. Both servers' `$indexStats`
return no documents. If the collection exists on no cluster, the reply is
cluster 1's, as one server would reply: `NamespaceNotFound` from MongoDB or
an empty list from DocumentDB for `listIndexes`, and an empty result for
`$indexStats`.

**Errors.** As for `collStats`, an error from cluster 1 (an invalid option
or batch size, a view) is relayed unchanged, and an error from another
cluster, or a cluster that can't be reached, fails the command with that
cluster's error prefixed with the cluster name. The reserved
`shardshim_meta` database, database names that differ only in case from
one holding sharded collections, and a top-level field given twice are
rejected before anything is sent, and so is, on sharded collections,
`cursor.batchSize` given twice, with MongoDB's `IDLDuplicateField` error
(DocumentDB would use one of the copies). DocumentDB also accepts
`listindexes` in lower case; MongoDB doesn't, and neither does the shim
(`CommandNotFound`).

**Restoring the indexes.** The rolled-up specifications are the clusters'
own, and can be passed to `createIndexes`, through the shim or on each
cluster. Two DocumentDB
limitations apply to any specification it returns, with or without the
shim: its `createIndexes` rejects the `v` field (mongorestore drops `v`
unless `--keepIndexVersion` is given), and it can't create a text index
from the key it reports for one (`{_fts: "text", _ftsx: 1}`).

### Creating and dropping indexes (createIndexes and dropIndexes)

The drivers' and the shell's index helpers (`createIndex()`,
`createIndexes()`, `Indexes().CreateOne()` / `CreateMany()`, `dropIndex()`,
`dropIndexes()`, `Indexes().DropOne()` / `DropWithKey()` / `DropAll()`, …)
all send the `createIndexes` and `dropIndexes` commands, so they all work
through the shim.

On an **unsharded** collection, both commands run on cluster 1 and its
reply is relayed unchanged.

On a **sharded** collection, both run on **every cluster in parallel**, and
succeed only if they succeed on every cluster. Create an index on the shard
key of each sharded collection, because every query uses it. If the
collection doesn't exist on a cluster yet, `createIndexes` creates it there,
as on one server, so creating the indexes up front gives every cluster the
same indexes. The reply is mongos's: `{raw: {<cluster>: <its reply>}, ok: 1}`,
with the first cluster's `writeConcernError`, if any, its message prefixed
with the cluster name.

Before anything is sent, the shim rejects index specifications that it
couldn't create correctly on every cluster:

- **A unique index whose key doesn't include the shard key**
  (`CannotCreateIndex`, 67). Each cluster can only enforce uniqueness among
  its own documents. If the key includes the shard-key field, anywhere in
  the key, documents with equal values of the key's fields have the same
  shard key, so they are on the same cluster and uniqueness holds across
  clusters. (mongos requires the shard key as a *prefix* of the key, because
  it splits data by ranges; hashing a single field doesn't need that.) Any
  value of `unique` other than `false`, `0` and `null` counts as unique,
  because DocumentDB takes, for example, `"yes"` as true.
- **An index collation** (`NotImplemented`, 238). Queries on sharded
  collections can't specify a collation (see
  [How routing works](#how-routing-works)), so they couldn't use the index for
  strings, and a case-insensitive unique index would treat shard-key values
  as equal that live on different clusters.
- **A field given twice in an index specification**
  (`IDLDuplicateField`, 40413): both servers use the last copy, and the shim
  checks the first.

Anything else, such as an invalid option, is left to the clusters, which
reject it alike: when **every cluster fails with the same error code**,
nothing changed anywhere, and the error is relayed as one server returns it
(cluster 1's error unchanged, another cluster's prefixed with its name).

**When some clusters fail**, nothing is rolled back. An index build that
timed out may still be running on its cluster, and a cluster may have had
the index before, so dropping it again could destroy an index the command
never created. Instead, the error names every cluster that failed, with its
error, and carries every cluster's reply under `raw`; its code is the first
failed cluster's. `listIndexes` shows the difference in
`inconsistentIndexes`. **Both commands are safe to rerun**, and rerunning
them is how to finish them:

- `createIndexes` does nothing on a cluster that already has the indexes,
  and builds them on the others.
- `dropIndexes` counts a cluster where what it drops doesn't exist
  (`IndexNotFound` for an index given by name or key pattern, or
  `NamespaceNotFound` for the collection) as done. When no cluster drops
  anything, because the index or the collection exists nowhere, the error
  is the one a single server returns. With an **array of names**
  (MongoDB only: DocumentDB doesn't support it), `IndexNotFound` means that
  at least one of them is missing and the cluster dropped none, so the
  shim checks with `listIndexes` whether the cluster still has any of them:
  if it does, the cluster counts as failed.

A build that times out keeps running on its cluster, on MongoDB and on
DocumentDB (closing the connection doesn't stop it). Rerunning
`createIndexes` waits for it on MongoDB; on DocumentDB, which builds one
index at a time per collection, the rerun fails on that cluster with code
40333 until the build finishes.

### Timeouts

`maxTimeMS` from the client, including the one drivers derive from context
deadlines, is forwarded once and enforced by the cluster. When a write batch
is split into several chunks for one cluster, each chunk gets the full
`maxTimeMS`. `backendTimeout` is the shim's own safety net. When it expires,
the client gets `NetworkTimeout` (89).

`createIndexes` uses `indexBuildTimeout` (3 hours by default) instead of
`backendTimeout`, because index builds on large collections take long. If
the command sets a `maxTimeMS` from 1 to 2147483647, the shim's timeout is
that `maxTimeMS` plus 1 second instead, whether it is shorter or longer than
`indexBuildTimeout`. The extra second lets a cluster that enforces
`maxTimeMS` report its own `MaxTimeMSExpired` (50) first: MongoDB enforces it
and aborts the build, but **DocumentDB ignores `maxTimeMS` in
`createIndexes`**, so there only the shim's timeout applies, and the build
goes on (see above). A `maxTimeMS` of 0 means no limit to MongoDB; the shim
then applies `indexBuildTimeout`. Invalid values are left for the clusters
to reject. `dropIndexes` uses `backendTimeout`.

Connection string options that bound every operation on a cluster, such as
`socketTimeoutMS` or `timeoutMS` in a `shardUri`, also bound index builds,
and so do the client's own socket and operation timeouts, and
`shutdownTimeout` when the shim stops.

### Cluster failover

Errors such as `NotWritablePrimary`, `PrimarySteppedDown` or
`ShutdownInProgress` describe a state change of one cluster's replica set.
Drivers that saw them from the shim would mark the *shim* as unavailable, and
for shutdown errors would clear their whole connection pool, disrupting
traffic to every cluster. The shim therefore reports these errors as
`HostUnreachable` (6), or as `WriteConcernFailed` (64) inside
`writeConcernError`. The original code and message are kept in `errmsg`.
Each cluster's own driver connection follows the failover automatically.

### Errors

Errors produced by the shim use real MongoDB codes, so drivers surface them
like server errors. Errors from clusters are relayed unchanged, with the
cluster name prepended where several clusters are involved.

| Code | Name | When |
|---|---|---|
| 59 | CommandNotFound | Command not implemented by the shim |
| 115 | CommandNotSupported | cursors, transactions, authentication |
| 238 | NotImplemented | v1 limits within supported commands: extra predicates, non-equality operators, collation on sharded collections, ordered multi-cluster batches, multi-batch results, pipeline updates, rejected aggregation stages, stages after `$collStats` or `$indexStats` on sharded collections, `$indexStats` on a view of a sharded collection, a `cursor.batchSize` of `listIndexes` or `$indexStats` on a sharded collection that the servers treat differently, `listIndexes` by collection UUID, an index collation on a sharded collection, `explain`, database-level aggregations, `dbStats` scales that are fractional decimals or 2<sup>63</sup> or more, `collStats` scales that are fractional decimals or above 2<sup>31</sup>−1, and `$collStats` scales that are decimals or above 2<sup>31</sup>−1 |
| 61 | ShardKeyNotFound | A filter without shard-key equality, an aggregation on a sharded collection that doesn't start with a shard-key `$match`, or a document without the shard key |
| 66 | ImmutableField | An update would change or remove the shard key |
| 67 | CannotCreateIndex | A unique index on a sharded collection whose key doesn't include the shard key |
| 2 | BadValue | Unsupported shard-key value type, or a document that contains the shard-key field more than once |
| 40413 | IDLDuplicateField | A command, an update/delete statement, a `$collStats` specification on a sharded collection, the `cursor` of `listIndexes` or `$indexStats` on a sharded collection, or an index specification of `createIndexes` on a sharded collection that contains a field twice, with MongoDB's error message |
| 72 | InvalidOptions | `lsid` / `txnNumber`, empty or oversized batches |
| 73 | InvalidNamespace | Access to the reserved `shardshim_meta` database, or a database name that differs only in case from one holding sharded collections |
| 6 / 89 | HostUnreachable / NetworkTimeout | A cluster is unreachable or failing over, or `backendTimeout` (`indexBuildTimeout`, or `maxTimeMS` plus 1 second, for `createIndexes`) expired |
| 9, 14 | FailedToParse, TypeMismatch | Malformed commands or messages |

### Topology guard

Placement is `hash mod N`, so reordering, adding or removing clusters would
silently send queries for existing documents to the wrong cluster.
Resharding is not supported. To protect against configuration mistakes, the
shim stores a marker document in `shardshim_meta.topology` on each cluster.
The marker records the cluster's position, the cluster count, and the sharded
collections with their shard keys. On every start, the shim **refuses to run**
in any of these cases:

- a cluster is not at its recorded position, or the number of clusters
  changed;
- a recorded sharded collection was removed from `sharded-collections` (its
  documents are spread over all clusters), or its `shardKey` changed;
- a collection newly added to `sharded-collections` already holds documents
  on any cluster, because those documents weren't placed by the shard key.
  Adding new, empty collections is fine.

The `shardshim_meta` database can't be accessed through the shim. Only set
`verifyTopology: false` when you deliberately reuse clusters with a
different topology, for example in benchmarks.

### Indexes

Create indexes through the shim (see [Creating and dropping
indexes](#creating-and-dropping-indexes-createindexes-and-dropindexes)): it
creates them on every cluster for sharded collections, and on cluster 1 for
unsharded ones. In particular, create an index on the shard key of each
sharded collection, because every query uses it. Unique indexes are only
enforced *per cluster*, which is why the shim only creates unique indexes
that include the shard key. The `_id` index is the exception: every cluster
has its own, so `_id` is unique across clusters only when `_id` is the
shard key.

Indexes created directly on the clusters, bypassing the shim, must be
created on every cluster; the shim can't check them. `listIndexes` through
the shim shows the indexes of a sharded collection on every cluster, and
lists in `inconsistentIndexes` those that are missing on a cluster or differ
between clusters (see [Index lists and
statistics](#index-lists-and-statistics-listindexes-and-indexstats)).
Creating an index also creates the collection, so create the indexes up
front: a cluster on which the collection doesn't exist yet has none of
them, and the collection it creates on the first insert has only `_id_`.

## Using Amazon DocumentDB as the clusters

Each DocumentDB cluster is one shard. Use the **cluster endpoint** with
`replicaSet=rs0` and **`retryWrites=false`**. DocumentDB supports retryable
writes, but they cost performance, so turning them off is the recommended
setting. Either way, the shim forwards each write to a cluster at most once
(see [Sessions, transactions and retryable
writes](#sessions-transactions-and-retryable-writes)). For example:

```
mongodb://my-cluster.cluster-xxxx.us-east-1.docdb.amazonaws.com:27017/?replicaSet=rs0&readPreference=primary&retryWrites=false
```

If TLS is enabled on the cluster (the default), add
`&tls=true&tlsCAFile=/path/to/global-bundle.pem`. The full test suite in
`test/e2e` passes against DocumentDB 8.0 (see [Testing](#testing)).

## Security

- **Client connections are unauthenticated in v1** ([#1](../../issues/1)).
  The shim reaches every cluster with the configured credentials, so anyone
  who can connect to the shim's port can read and write the clusters. Bind
  `listen` to a private address and restrict access with security groups or
  firewall rules. Client `saslStart`/`authenticate` commands are rejected, so
  connect without credentials.
- The client listener has no TLS in v1. The connections to the clusters can
  use TLS through the connection-string options.
- Credentials are read from the environment, never from the config file.

## Testing

```sh
make mongod     # downloads MongoDB 8.0 server binaries to ~/.local/mongodb (checksum verified)
make cover      # all tests, module-wide coverage, fails below 100%
make test-race  # all tests with the race detector
make test-differential  # only the differential tests (shim vs. an unsharded MongoDB), verbose
make bench      # Go micro-benchmarks for hashing and routing
```

The suite has **100% statement coverage** of every package, measured with
`-coverpkg=./...` and enforced in CI.

- **Unit tests** cover each package. Strict recursive BSON validation
  (including a fuzz test that every accepted document can be read without
  panicking), wire framing, malformed messages, hash
  pinning and distribution, canonicalization, filter and update validation,
  config validation, and the router run against a scriptable fake backend.
  The fake backend covers merge and remap logic, chunking, partial failures
  and timeouts.
- **Integration tests** (`internal/backend`, `cmd/...`) start real
  single-node `mongod` replica sets on random ports.
- **End-to-end tests** (`test/e2e`) put the official Go driver in front of an
  in-process shim with 3 real clusters. They verify, by reading each cluster
  directly, where every document lands. They cover all key types, numeric
  equivalence, multi-cluster `InsertMany`/`BulkWrite` with remapped error and
  upsert indexes, shard-key immutability, rejections, cursor limits, batches
  over 16 MiB, unacknowledged writes, the legacy handshake, concurrency, and
  context deadlines. Aggregations are compared with the same pipeline run
  directly on the owning cluster, while decoy documents planted on the other
  clusters prove that the shim reads only the owner. `dbStats` is compared
  with every cluster's own `dbStats`, read directly. `collStats` and
  `$collStats`, with every option and several scales, are compared with
  every cluster's own statistics for the same scale, read directly just
  before and after (values that change in between, such as cache counters,
  must lie between the two readings), on sharded collections that exist on
  every cluster, on some, and on none, and on unsharded collections. Their
  rolled-up values are checked against the per-cluster entries by
  `internal/testutil/statscheck`, an implementation of the roll-up rules
  that is independent of the shim's. `listIndexes` and `$indexStats` are
  compared in the same way with every cluster's own, for every index kind
  (single-field, compound, unique and sparse, partial, TTL, text, hidden),
  an index on one cluster only, collections on every cluster, on one and on
  none, views and unsharded collections; the tests also check the drivers'
  `Indexes().List()`, that a cursor the shim can't return is killed on the
  cluster, and that the rolled-up specifications re-create the same indexes
  with `createIndexes`. Indexes created and dropped with the drivers'
  helpers are checked on every cluster directly, including a unique index
  that includes the shard key (and is enforced), commands that fail on one
  cluster only and are then rerun to completion, a collection that exists on
  one cluster only, and the rejected specifications, which must leave every
  cluster unchanged.
- **Differential tests** (`test/differential`) run every supported operation
  both through the shim and against a single unsharded MongoDB, and compare
  the results (see below).
- **Load verification** (`cmd/shimverify`) runs a high-rate concurrent
  workload through a deployed shim, and checks every reply and the final
  contents of every cluster against a model and, optionally, against a
  single unsharded reference deployment (see
  [Load verification](#load-verification-shimverify)).

To run the same suites against existing clusters, for example DocumentDB,
instead of local mongods:

```sh
export SHARDSHIM_TEST_SHARD_URIS="mongodb://c1:27017/?replicaSet=rs0&retryWrites=false,mongodb://c2:...,mongodb://c3:..."
export MONGO_3S_USERNAME=... MONGO_3S_PASSWORD=...
go test ./test/e2e ./internal/backend
```

Tests that need server features DocumentDB lacks, or that rewrite topology
markers, skip themselves on external clusters.

### Differential tests

`test/differential` checks that the shim behaves exactly like one unsharded
MongoDB. Each test runs the same steps on two deployments:

- **the shim**, in process, routing to 3 clusters (local single-node replica
  sets, or the clusters in `SHARDSHIM_TEST_SHARD_URIS`);
- **the reference**, a single unsharded deployment: a local **standalone
  `mongod`** (not a replica set) reached with a **direct connection**, or the
  deployment in `SHARDSHIM_TEST_REFERENCE_URI`.

After every step the harness checks three things:

1. **The replies are identical.** Fields that describe one particular server
   (`$clusterTime`, `operationTime`, `electionId`, `opTime`, …) are removed
   first, and the top-level fields are compared regardless of their order.
   Types count: `int32(1)` and `int64(1)` differ. A `find` must return its
   whole result in the shim's first batch, and that result must equal the
   reference's complete cursor. Results are compared in order when the
   command sorts, and as multisets otherwise. An `aggregate` is also run
   directly on the cluster that owns the shard key of its leading `$match`
   (cluster 1 for unsharded collections), and the shim's result must equal
   that cluster's too.
2. **The data is identical.** The complete contents of every test
   collection, read directly from the 3 clusters and combined, must equal
   the reference's, including field order and BSON types.
3. **Every document is on the right cluster.** Documents of sharded
   collections must be on the cluster that owns their shard key, and
   unsharded documents on cluster 1.

Every step also declares its expected outcome: success, an error code, a
number of write errors, or a number of returned documents. Two identical
failures caused by a broken test therefore can't pass as parity.

The suites cover every command the shim handles:

- the handshake commands (`hello`, `isMaster`, `ping`, `buildInfo`,
  `whatsmyuri`, `endSessions`);
- `insert`: every shard-key type, BSON value fidelity, single- and
  multi-cluster batches, write errors, validation, generated `_id`s, batches
  over 16 MiB, and `w:0`;
- `find`: shard-key equality forms; projection, sort, skip, limit,
  batchSize, hint, min/max, returnKey, read concern and the other options;
  relayed errors; first-batch boundaries; and arbitrary filters on
  unsharded collections;
- `update`: the update operators, except `$currentDate`, whose timestamps
  differ between servers; replacements; upserts; multi-cluster batches with
  remapped indexes; and options;
- `delete`: on sharded and unsharded collections;
- `aggregate`: shard-key equality forms in the leading `$match`, followed by
  `$sort`, `$skip`, `$limit`, `$project`, `$addFields`/`$set`, `$unset`,
  `$replaceRoot`/`$replaceWith`, `$unwind`, `$group` with its accumulators,
  `$count`, `$sortByCount`, `$bucket`, `$facet`, `$sample`, `$redact` and
  later `$match` stages; the options (`cursor.batchSize`, `hint`,
  `maxTimeMS`, `readConcern`, `let`, `allowDiskUse`, …); relayed errors;
  first-batch boundaries; and arbitrary pipelines on unsharded collections;
- `dbStats`: empty and populated databases with and without sharded
  collections, a configured sharded collection that doesn't exist, views,
  deletes and drops, the `scale` forms (integers, doubles, decimals, huge and
  invalid values), `freeStorage`, options and relayed errors. Storage sizes
  depend on how the data is spread over servers, so a dedicated comparison
  checks that `collections` (allowing for configured sharded collections the
  reference doesn't hold), `views`, `objects`, `dataSize`, `avgObjSize`,
  `scaleFactor` and `ok` equal the reference's, that `shardedCollections` is
  the configured count, that every other field is the sum of the clusters'
  own `dbStats` (with a small tolerance for `fsUsedSize`, which changes with
  any disk write), and that the fields, their order and their types are the
  reference's plus `shardedCollections`;
- `collStats` and `$collStats`: sharded collections on every cluster and on
  some, a configured sharded collection that doesn't exist, an unsharded
  one, every `$collStats` option, the scale forms, the lower-case name, and
  relayed errors (invalid scales and options, views). Storage sizes depend
  on how the data is spread, so a dedicated comparison checks that `count`,
  `size`, `avgObjSize`, `numOrphanDocs`, `nindexes`, `capped`,
  `scaleFactor`, the index names in `indexSizes` and `ns` equal the
  reference's, with their types, that the fields are the reference's in
  its order without the engine internals (`wiredTiger`, `indexDetails`,
  `indexBuilds`) and DocumentDB's per-call `lastReset`, and that every
  other value is the roll-up of the per-cluster entries under `shards`
  (`internal/testutil/statscheck`);
- `listIndexes`: with every index kind on every cluster, the shim's reply
  without `shards` and `inconsistentIndexes` must be the reference's
  (DocumentDB's `waitedMS` aside), with every batch size, the options,
  `includeIndexBuildInfo`, the drivers' `Indexes().List()` and
  `ListSpecifications()`, missing collections, views, unsharded
  collections and relayed errors; `inconsistentIndexes` must be empty and
  the roll-up must follow the rules (`statscheck`);
- `$indexStats`: the index names, `key`, `spec` and the field names and
  types must be the reference's, and the counters the roll-up of the
  per-cluster documents (`statscheck`), with batch sizes, missing and
  unsharded collections, views of unsharded collections and relayed
  errors;
- `createIndexes` and `dropIndexes`: on sharded collections (sharded on a
  field and on `_id`) and unsharded ones, after every step every cluster
  that holds the collection must have exactly the reference's index
  specifications (cluster 1 only, for unsharded collections), and for
  sharded collections every cluster's reply under `raw` must equal the
  reference's reply (without `commitQuorum`, which only replica sets
  report, when the reference is a standalone), with every index kind,
  unique indexes that include the shard key, rerunning a creation, options
  (`comment`, `maxTimeMS`, `writeConcern`), drops by name, key pattern,
  array and `"*"`, a collection that exists nowhere, the drivers' helpers,
  and the errors that every cluster reports alike (name and option
  conflicts, invalid specifications, missing indexes, the `_id` index);
- the driver's CRUD, `Aggregate`, `CountDocuments` and `BulkWrite` APIs.

Harness self-tests create divergences behind the harness's back and check
that it reports each one, so a broken comparison can't make the suite pass
vacuously.

**Running them.** Locally, after `make mongod`:

```sh
make test-differential                                  # verbose
go test -count=1 ./test/differential                    # quiet
go test -count=1 -run 'TestUpdate' -v ./test/differential  # a subset
```

They also run as part of `make cover`, `make test-race` and CI. The harness
starts 3 replica sets and 1 standalone `mongod` on random local ports, and
removes them afterwards.

Against external deployments, for example DocumentDB, set both the 3 clusters
and a **separate** reference deployment. The reference must be of the same
database type and must not be one of the clusters. The harness refuses to
compare external clusters with a local `mongod`.

```sh
export SHARDSHIM_TEST_SHARD_URIS="mongodb://c1:27017/?replicaSet=rs0&retryWrites=false,mongodb://c2:...,mongodb://c3:..."
export SHARDSHIM_TEST_REFERENCE_URI="mongodb://ref:27017/?replicaSet=rs0&retryWrites=false"
export MONGO_3S_USERNAME=... MONGO_3S_PASSWORD=...   # used for the clusters and the reference
go test -count=1 -v ./test/differential
```

When all the URIs are DocumentDB endpoints (`*.docdb.amazonaws.com`), the
cases whose outcome differs on DocumentDB expect DocumentDB's outcome. The
shim's replies and data are still compared with the reference's. These cases
cover:

- features DocumentDB doesn't support: `let` (also in aggregations), collation, pipeline updates,
  `hint` on deletes, `returnKey`, `allowDiskUse`, `noCursorTimeout`,
  non-`$jsonSchema` validators, and the JavaScript, Symbol,
  JavaScript-with-scope and DBPointer types;
- the error codes DocumentDB uses for invalid commands;
- the handshake fields that DocumentDB omits and the shim sends as mongos
  does (`connectionId`, `helloOk`, `gitVersion`, `modules`, `debug`), and
  `endSessions`, which DocumentDB rejects and the shim accepts;
- `dbStats` options that DocumentDB doesn't check (unknown fields, a
  non-boolean `freeStorage`) or rejects with other codes (a `null` or
  string `scale`);
- `collStats` and `$collStats`: DocumentDB's `Collection not found` (10)
  for a missing collection, its error for views (167), the unknown fields
  it ignores, the string scale it rejects with another code, its lack of
  `latencyStats` (51079), and the lower-case `collstats`, which it doesn't
  know;
- `listIndexes` and `$indexStats`: DocumentDB's empty list for a missing
  collection, its reply to `{listIndexes: 1}` (an empty list), the unknown
  and duplicated fields it accepts, and its error for an invalid
  `$indexStats` specification (37);
- commands with duplicated fields, which DocumentDB accepts and the shim
  rejects as MongoDB does. `TestDuplicatedFields` skips itself on
  DocumentDB, and `test/e2e` checks that the shim rejects them in front of
  DocumentDB.

On 2026-12-21 the whole suite passed against DocumentDB 8.0.3 (4 clusters,
each a single db.r8g.large instance, 3 behind the shim and 1 as the
reference), with no differences between the shim and the reference. On
2026-12-28 it passed again, including the aggregation tests, and later that
day the `dbStats` tests, then the `collStats` tests (53 tests passed,
`TestDuplicatedFields` skipped itself), and then the `listIndexes` and
`$indexStats` tests, with 3 clusters behind the shim.
For those runs the reference was a separately named database on the first
cluster, not a fourth cluster.

**Intentional differences** between the shim and a single server, which
aren't compared:

- the mongos-style handshake: `msg: "isdbgrid"`, no
  `logicalSessionTimeoutMinutes`, and the reported `maxWireVersion` and
  `buildInfo` version. The tests check that these are never newer than the
  reference's;
- `buildInfo` sent as a legacy `OP_QUERY`, which the shim accepts for older
  drivers and mongod 5.1+ rejects (see [Handshake](#handshake));
- values that differ between any two servers: generated `ObjectId`s, which
  are masked, and `$currentDate` and `showRecordId`, which aren't tested;
- top-level `find` and `aggregate` reply fields besides `cursor` and `ok`:
  the shim builds these replies itself, so it doesn't relay, for example,
  the `waitedMS` field that DocumentDB adds (`shimverify` ignores `waitedMS`
  when it compares replies);
- `dbStats` storage sizes, `indexes` and `fs*` sizes, which are checked
  against the sum of the clusters instead (see above);
- `collStats` and `$collStats` storage sizes, counters and the per-cluster
  `shards` entries, which are checked against the roll-up rules instead,
  and the `sharded`, `shards`, `host` and `localTime` fields that the shim
  adds or sets (see above);
- the `shards` and `inconsistentIndexes` fields of `listIndexes` on sharded
  collections, DocumentDB's `waitedMS` there, and the complete first batch
  that the shim returns whatever the batch size; `$indexStats` counters,
  `host` and `shards` (see above);
- `_id` uniqueness across clusters when `_id` isn't the shard key (see
  [Indexes](#indexes)), so test data uses distinct `_id`s;
- documents that contain the shard-key field twice, which MongoDB stores and
  the shim rejects on sharded collections (see [Duplicated fields](#duplicated-fields));
- the replies of `createIndexes` and `dropIndexes` on sharded collections,
  which hold every cluster's reply under `raw` (each is compared with the
  reference's instead, see above);
- `createIndexes` and `dropIndexes` with a top-level field twice, and
  `createIndexes` with a field twice in an index specification, which
  MongoDB runs with the last copy and the shim rejects (see
  [Duplicated fields](#duplicated-fields)), and unique indexes without the
  shard key and index collations on sharded collections, which the shim
  rejects (see [Creating and dropping
  indexes](#creating-and-dropping-indexes-createindexes-and-dropindexes));
- everything the shim rejects on purpose (see
  [What is supported](#what-is-supported)), which `test/e2e` covers;
- behaviour that depends on the reference being a standalone server, such as
  write-concern tag modes, which exist only on replica sets.

**When you add or extend a supported operation, you must extend the
differential tests.** That applies to a new command, and to a new option,
operator or filter shape for an existing command. Add cases under
`test/differential`, and list the covering tests for each command in
`coveredCommands` (`test/differential/coverage_test.go`).
`TestEveryHandledCommandIsCovered` enforces the command level. It sends
every command name the reference knows to the shim, and fails if the shim
handles a command that has no differential coverage, or if
`coveredCommands` names a test that doesn't exist. New options and operators
within an existing command can't be detected automatically, so reviewers
should check that they have differential cases (see the pull request
checklist).

### Load verification (shimverify)

The differential tests compare the shim with a single server one step at a
time. `shimverify` asks the same question under load: with many concurrent
clients at a high operation rate, is the outcome through the shim, with the
documents spread over several clusters, exactly the outcome on one unsharded
deployment?

It runs a seeded mix of every operation the shim routes:

- point `find`s, some with a projection;
- aggregations with a shard-key `$match`, followed by a `$limit` or a
  `$project`;
- single inserts, which fail with a duplicate key error if the document
  exists;
- unordered insert batches spanning clusters, and ordered insert batches on
  one cluster;
- `$set`/`$inc` updates and replacement upserts;
- deletes;
- unordered update batches (mixing updates and upserts) and delete batches
  spanning clusters;
- concurrent `$inc`s of a few shared "hot" documents.

Shard-key values alternate between int64 and string, and filters use the
value itself, `$eq`, or a numerically equal int32 or double.

Three independent checks run:

1. **Every reply has the expected outcome.** An in-memory model of every
   document predicts each reply: `n`, `nModified`, the upserted `_id`s and
   their indexes, the indexes of duplicate-key write errors, and the exact
   document a `find` or an aggregation returns (every field, value and BSON
   type).
2. **The shim's replies equal the reference's** (with `-reference`).
   - `-mode lockstep` (the default) sends every command to the shim and to the
     reference concurrently, and compares the two normalized replies byte for
     byte, as the differential tests do. The rate is then limited by the
     reference.
   - `-mode sequential` first runs the workload on the shim at its full rate,
     then runs the identical workload on the reference: the same commands,
     the same number per worker. This mode is meant for measuring a
     multi-cluster deployment beyond what one cluster can sustain.
3. **The final contents are correct.** The collection is read directly from
   every cluster and from the reference. Every document must:
   - be on the cluster that owns its shard key;
   - exist exactly once if, and only if, the model expects it;
   - have exactly the model's fields and values;
   - be byte-for-byte identical to the reference's copy, field order
     included.

The outcome is deterministic although the workers run concurrently. Every
worker owns a disjoint set of keys and draws its operations from its own
seeded random generator, so the final state of a document depends only on
that worker's sequence of operations. The hot documents are the exception:
all workers increment them concurrently, and their final counters are sums,
which don't depend on the order.

Before the workload starts, a **preflight probe** inserts a few documents
through the shim and checks on which clusters they land. The run stops with
an explanation if `-clusters` doesn't list exactly the shim's clusters in the
shim's order, or if the shim doesn't shard the collection on `-key`.

The first failure stops the workload, and up to `-max-failures` failures are
reported with the command and the replies involved. A Ctrl-C ends the mixed
workload early. What ran is still verified. In sequential mode the reference
replays exactly the operations the shim ran. A second Ctrl-C terminates the
process. The exit code is 0 if everything matched, 1 on a mismatch or an
error, and 2 for invalid flags.

Its own tests (`cmd/shimverify`) check that each kind of divergence is
detected. They inject faults into the shim's replies (a lost update, a wrong
`find` result, an extra reply field, errors), and change documents directly
on the clusters and the reference before the verification: misplaced,
duplicated, missing, unexpected and resurrected documents, changed fields,
reordered fields and changed counters.

**Running it.** Configure the shim with the test collection, by default
`shimverify.users`, sharded on `userId`:

```json
"sharded-collections": [ { "collectionNamespace": "shimverify.users", "shardKey": "userId" } ]
```

Then point `shimverify` at the shim, at the shim's clusters (in the same
order as `clusterEndpoints`), and at a **separate** reference deployment of
the same database type. For DocumentDB, this is a fourth cluster:

```sh
export MONGO_3S_USERNAME=... MONGO_3S_PASSWORD=...   # for the direct connections to the clusters and the reference
make build
./bin/shimverify -shim mongodb://127.0.0.1:27017/ \
  -clusters "mongodb://c1:27017/?replicaSet=rs0&retryWrites=false,mongodb://c2:...,mongodb://c3:..." \
  -reference "mongodb://ref:27017/?replicaSet=rs0&retryWrites=false" \
  -mode sequential -workers 256 -keys 1000000 -batch 20 -docsize 1000 -duration 5m
```

**`shimverify` drops `-db.-coll` on every cluster and on the reference**
before it starts. Without `-reference` it runs checks 1 and 3 against the
model only. `-json` prints the result, including per-phase throughput and
latency percentiles for each target. Its main flags:

| Flag | Default | Meaning |
|---|---|---|
| `-mode` | `lockstep` | `lockstep` or `sequential`, see above |
| `-workers` | `32` | concurrent workers |
| `-keys` | `100000` | documents the workers own, split between them |
| `-preload` | `0.5` | fraction of the keys inserted before the mixed workload |
| `-duration` / `-ops` | `30s` / `0` | run for a duration, or exactly `-ops` operations in total |
| `-batch` | `10` | documents or statements per batch operation |
| `-docsize` | `200` | approximate document size in bytes |
| `-hot` | `16` | hot documents that all workers increment |
| `-mix` | see `-help` | operation weights, for example `find=50,update=50` |
| `-seed` | `1` | seed of the workload; the same seed gives the same operations |

`shimverify` holds 40 to 60 bytes per key in memory, so 10 million keys need
about 400 to 600 MB.

## Performance

How do insert and find throughput scale as clusters are added behind the
shim? The study was measured on 2026-12-16 with
[`scripts/scaling.sh`](scripts/scaling.sh) and
[`cmd/shimbench`](cmd/shimbench). Raw results are in
[`bench-results/`](bench-results/).

**Setup**

- **Clusters:** 5 Amazon DocumentDB 8.0 clusters, each a single
  **db.r8g.large** instance (2 vCPU, 16 GiB) with I/O-Optimized storage, all
  in us-east-1c.
- **Client and shim:** `shimbench` and `shardshim` ran on one r9g.4xlarge EC2
  instance (16 vCPU) in the same AZ.
- **For each N = 1…5:** the shim was started in front of the first N
  clusters, with `shimbench.users` sharded on `userId`.
- **Insert phase:** 60 s of unordered `InsertMany`, 128 concurrent workers,
  documents of about 1 KB, unique sequential keys. A `{userId: 1}` index
  was created first on every cluster.
- **Find phase:** 60 s of `FindOne({userId: k})`, 128 workers, `k` uniformly
  random over the keys just inserted.
- **Baseline:** the same workloads run **directly against cluster 1**,
  without the shim.
- Scaling factors are relative to "shardshim, 1 cluster". Every run had zero
  errors.

**Client batches of 100 documents**

| Setup | Insert docs/s | Insert scaling | Insert p50 / p99 ms | Find ops/s | Find scaling | Find p50 / p99 ms | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| direct, 1 cluster | 34,701 | 0.99x | 356.5 / 754.3 | 12,254 | 0.97x | 7.39 / 57.28 | 0 |
| shardshim, 1 cluster(s) | 35,017 | 1.00x | 349.9 / 707.9 | 12,623 | 1.00x | 7.66 / 38.88 | 0 |
| shardshim, 2 cluster(s) | 62,715 | 1.79x | 190.5 / 443.3 | 23,392 | 1.85x | 2.18 / 32.71 | 0 |
| shardshim, 3 cluster(s) | 84,468 | 2.41x | 140.8 / 319.6 | 31,598 | 2.50x | 0.86 / 30.98 | 0 |
| shardshim, 4 cluster(s) | 104,630 | 2.99x | 115.6 / 237.5 | 36,713 | 2.91x | 0.73 / 31.52 | 0 |
| shardshim, 5 cluster(s) | 110,133 | 3.15x | 108.8 / 235.2 | 43,054 | 3.41x | 0.69 / 29.59 | 0 |

**Client batches of 500 documents**

| Setup | Insert docs/s | Insert scaling | Insert p50 / p99 ms | Find ops/s | Find scaling | Find p50 / p99 ms | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| direct, 1 cluster | 37,627 | 1.00x | 1673.9 / 2997.6 | 12,549 | 1.02x | 7.38 / 50.06 | 0 |
| shardshim, 1 cluster(s) | 37,783 | 1.00x | 1672.5 / 2714.8 | 12,250 | 1.00x | 7.63 / 42.21 | 0 |
| shardshim, 2 cluster(s) | 73,070 | 1.93x | 851.3 / 1558.7 | 22,966 | 1.87x | 2.19 / 31.52 | 0 |
| shardshim, 3 cluster(s) | 102,857 | 2.72x | 605.3 / 1081.9 | 28,765 | 2.35x | 0.80 / 36.36 | 0 |
| shardshim, 4 cluster(s) | 133,228 | 3.53x | 468.6 / 842.5 | 34,032 | 2.78x | 0.74 / 33.80 | 0 |
| shardshim, 5 cluster(s) | 160,763 | 4.25x | 386.8 / 724.0 | 40,629 | 3.32x | 0.71 / 30.56 | 0 |

**Findings**

- **The shim adds no measurable overhead.** With one cluster, the shim is
  within noise of connecting directly, for both inserts and finds. The shim
  used about 1.2 cores at 41k finds/s, and the load-generating host stayed
  more than 75% idle in every run.
- **Inserts scale nearly linearly when the per-cluster batch stays large:
  4.25x with 5 clusters at a client batch of 500, versus 3.15x at a batch of
  100.** Hashing spreads each client batch across all N clusters. At N=5, a
  batch of 100 therefore becomes five commands of about 20 documents each,
  and per-command overhead on the clusters starts to dominate. Each client
  batch also completes only when its slowest cluster does. Applications that
  insert in bulk should send bigger unordered batches as they add clusters.
- **Point finds scale to about 3.3–3.4x with 5 clusters.** Median latency
  drops from about 7.5 ms (one saturated cluster) to about 0.7 ms as the load
  spreads out. The limit is on the cluster side, not in the client or the
  shim:
  - Raising the client concurrency from 128 to 512 workers at N=5 added only
    9% throughput (41.0k → 44.7k finds/s), while latency rose.
  - CloudWatch showed the clusters at roughly 70–98% CPU during the find
    phase.
  - Per-cluster find throughput at N=5 (about 8–9k/s) is lower than the
    single cluster's 12.5k/s, with per-cluster datasets of similar size
    (about 1.9M versus 2.3M documents). These measurements don't explain the
    gap.

To reproduce:

```sh
export MONGO_3S_USERNAME=... MONGO_3S_PASSWORD=...
export SHARDSHIM_BENCH_ENDPOINTS="mongodb://c1:27017/?replicaSet=rs0&retryWrites=false,mongodb://c2:...,..."
BATCH=500 scripts/scaling.sh bench-results/my-run
```

`make bench` runs the Go micro-benchmarks, which need no database. On the
r9g.4xlarge they measure:

- canonicalizing and hashing a key: about 48 ns;
- validating a shard-key filter: about 70 ns;
- routing a find: about 2.8 µs;
- splitting and merging a 100-document insert across 3 shards: about 38 µs.

All of these are small next to network round-trips.

## Project layout

```
cmd/shardshim        the router binary
cmd/shimbench        load generator used for the performance tests
cmd/shimverify       load verification: concurrent workload checked against a model and a reference
internal/wire        OP_MSG / OP_QUERY / OP_REPLY framing
internal/shardkey    canonicalization, hashing, filter/update rules
internal/router      command dispatch, handshake, write splitting & reply merging, dbStats, collStats and index roll-ups
internal/backend     cluster connections (official Go driver), topology markers
internal/server      TCP server, connection loop, graceful shutdown
internal/config      JSON configuration
internal/testutil    starts throw-away mongod replica sets and standalones for tests
internal/testutil/statscheck  the collStats, listIndexes and $indexStats roll-up rules, implemented independently, for the tests
test/e2e             end-to-end tests with a real driver
test/differential    differential tests: shim vs. one unsharded MongoDB
scripts/             scaling benchmark, coverage gate, mongod installer
```

## Roadmap

These are tracked as GitHub issues:

- [#1](../../issues/1) Authentication for client connections
- [#2](../../issues/2) Cursor support (`getMore` / `killCursors`) via shim-side cursor ids
- [#4](../../issues/4) `find` with shard-key equality plus additional `$and` predicates
- [#5](../../issues/5) Aggregations with shard-key equality plus additional `$and` predicates
- [#6](../../issues/6) Ordered batch inserts spanning clusters
- [#7](../../issues/7) Ordered batch updates, upserts and deletes spanning clusters

## License

Apache License 2.0. See [LICENSE](LICENSE).
