# Big Data Systems Final Project

## MongoDB Analytics and Systems Behavior, with an Apache Spark Comparison

An experimental study of how data access, indexing, partitioning, joins, caching, replication, and storage-engine behavior affect analytical workloads. The project uses **Statcast pitch-level data** for MongoDB experiments and a Spark comparison, plus separate synthetic datasets for controlled skew and replication tests.

The emphasis is on explaining **why a query behaves as it does**, using execution plans, documents and keys examined, shard distributions, cache counters, and repeated measurements—not just elapsed time.

> **Repository scope:** This repository contains ten experiment scripts and a MongoDB sharded-cluster Docker Compose configuration. It is an experiment record, not a self-contained, one-command benchmark. The Statcast dataset, its original ingestion pipeline, the external Spark lab environment, and the original result files are not included.

## Experiments

| Script | Topic | What it examines |
|---|---|---|
| [`q1.sh`](q1.sh) | Query scope | Filtering fastballs, aggregating average release speed, and joining pitches to a reference collection. |
| [`q2.sh`](q2.sh) | Partitioning | Shard keys, chunk ranges, documents and bytes per shard, and routing for individual document lookups. |
| [`q3.sh`](q3.sh) | Shuffle and execution | MongoDB aggregation plans and a Spark grouping query, including Spark's physical plan and shuffle evidence. |
| [`q4.sh`](q4.sh) | Distributed execution | Standalone baseline, two-shard cluster initialization, data migration, and sharded aggregation plans. |
| [`q5.sh`](q5.sh) | Filtering and indexing | Collection scans versus indexed access for `release_speed >= 100`, with an optional forced-scan control. |
| [`q6.sh`](q6.sh) | Join strategies | `$lookup` algorithm selection on a standalone server and join placement in a sharded cluster. |
| [`q7.sh`](q7.sh) | Shard-key skew | Balanced versus skewed synthetic data, controlled range placement, and repeated per-shard measurements. |
| [`q8.sh`](q8.sh) | Caching and materialization | WiredTiger cache counters, explicitly materialized pitch counts, and materialization staleness. |
| [`q9.sh`](q9.sh) | Replication and write concerns | Majority-loss behavior and acknowledged-write timing with `w: 1` versus `w: "majority"`. |
| [`q10.sh`](q10.sh) | Index and storage internals | Compound indexes, covered queries, planner behavior, compression, journaling, checkpoints, and snapshot reads. |

[`docker-compose.yml`](docker-compose.yml) defines the shared sharded cluster used by Q2, Q4, Q6, and Q10. Q7 and Q9 create their own isolated Docker environments.

## Experimental Environments

### Standalone MongoDB

Several experiments operate on an existing standalone MongoDB container containing `project.statcast`. Some scripts default to `bds-mongodb`; others retain a container ID from the original environment and must be edited before use.

This deployment uses `mongod` directly. It does **not** use `mongos` or distribute work across shards.

### Shared two-shard cluster

The Compose configuration uses the `mongo:8.0` image for four services:

| Service | Role | Replica-set name |
|---|---|---|
| `cfg` | Configuration server | `cfgrs` |
| `shard1` | First data shard | `shard1rs` |
| `shard2` | Second data shard | `shard2rs` |
| `mongos` | Query router | Not applicable |

```mermaid
flowchart LR
    Client[Client / mongosh] -->|Host port 27018| Router[mongos]
    Router -. Cluster metadata .-> Config[cfg / cfgrs]
    Router --> Shard1[shard1 / shard1rs]
    Router --> Shard2[shard2 / shard2rs]
```
