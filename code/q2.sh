#!/usr/bin/env bash
# Q2 (partitioning): shows how MongoDB divides project.statcast across shards.
# Run from the project folder, against the sharded cluster (mongos).
set -euo pipefail

OLD_CONTAINER="f7003de28292"   # standalone mongo:8.0 (container name: "mongo")

# ---------------------------------------------------------------
# 1. Partitioning scheme: shard key + chunk ranges
# ---------------------------------------------------------------
docker compose exec mongos mongosh --quiet --eval '
  const cfg = db.getSiblingDB("config");
  const coll = cfg.collections.findOne({ _id: "project.statcast" });
  print("shard key:", JSON.stringify(coll.key));
  print("chunks (sorted by min):");
  cfg.chunks.find({ uuid: coll.uuid }, { _id: 0, min: 1, max: 1, shard: 1 })
    .sort({ min: 1 }).forEach(c => printjson(c));
  print("chunks per shard:");
  cfg.chunks.aggregate([
    { $match: { uuid: coll.uuid } },
    { $group: { _id: "$shard", chunks: { $sum: 1 } } }
  ]).forEach(r => printjson(r));
'

# ---------------------------------------------------------------
# 2. Resulting data split: documents and bytes per shard
# ---------------------------------------------------------------
docker compose exec mongos mongosh --quiet --eval '
  db.getSiblingDB("admin").aggregate([
    { $shardedDataDistribution: {} },
    { $match: { ns: "project.statcast" } }
  ]).forEach(r => printjson(r));
  db.getSiblingDB("project").statcast.getShardDistribution();
'

# ---------------------------------------------------------------
# 3. Routing: which shard owns individual documents
# ---------------------------------------------------------------
docker compose exec mongos mongosh --quiet project --eval '
  db.statcast.aggregate([{ $sample: { size: 8 } }, { $project: { _id: 1 } }])
    .forEach(d => {
      const p = db.statcast.find({ _id: d._id }).explain().queryPlanner.winningPlan;
      print(String(d._id), "->", p.shards.map(s => s.shardName).join(","));
    });
'
