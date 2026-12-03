#!/usr/bin/env bash
# Q7 (sharded skew): commands from the Phase 3 experiment.
# Run in WSL. This is the NEW two-shard MongoDB experiment, not the old standalone test.
# Review before running. New measurements may differ from original evidence.
set -euo pipefail

# This file records the full sequence. Execute numbered sections individually
# if containers/data already exist. Sections 1-5 are first-time setup/insertion.
# Direct docker commands target q7-* names, not your partners Compose services.

# QUESTION 7 — SHARD-KEY SKEW IN A TWO-SHARD MONGODB CLUSTER
# ========================================================
# Code used for the successful sharded experiment, organized in execution order.
# Run each labeled block separately in WSL, not in Compass or PowerShell.
# This is a command record, not a text file to execute wholesale.

# The experiment has ALREADY been completed. Do not recreate containers or reinsert
# records just to review the code. Keep original measurements; reruns may differ.
# All containers run on one laptop. Each replica set has one member for this lab.
# Original Statcast and the separate Q9 replica set are not changed.

# 1. CREATE NETWORK AND THREE MONGOD CONTAINERS (FIRST SETUP ONLY)
# --------------------------------------------------------------
docker network create q7-shard-net

docker run -d --name q7-config \
  --network q7-shard-net \
  mongo:8.0 \
  --configsvr --replSet q7config \
  --port 27017 --bind_ip_all \
  --wiredTigerCacheSizeGB 0.25

docker run -d --name q7-shard1 \
  --network q7-shard-net \
  mongo:8.0 \
  --shardsvr --replSet q7s1 \
  --port 27017 --bind_ip_all \
  --wiredTigerCacheSizeGB 0.25

docker run -d --name q7-shard2 \
  --network q7-shard-net \
  mongo:8.0 \
  --shardsvr --replSet q7s2 \
  --port 27017 --bind_ip_all \
  --wiredTigerCacheSizeGB 0.25

# 2. INITIALIZE REPLICA SETS (FIRST SETUP ONLY)
# -------------------------------------------
docker exec q7-config mongosh --quiet --eval '
rs.initiate({
  _id: "q7config",
  configsvr: true,
  members: [{ _id: 0, host: "q7-config:27017" }]
})
'

docker exec q7-shard1 mongosh --quiet --eval '
rs.initiate({
  _id: "q7s1",
  members: [{ _id: 0, host: "q7-shard1:27017" }]
})
'

docker exec q7-shard2 mongosh --quiet --eval '
rs.initiate({
  _id: "q7s2",
  members: [{ _id: 0, host: "q7-shard2:27017" }]
})
'

# Check all three; wait and repeat checks if necessary until each returns true:

docker exec q7-config mongosh --quiet --eval 'db.hello().isWritablePrimary'
docker exec q7-shard1 mongosh --quiet --eval 'db.hello().isWritablePrimary'
docker exec q7-shard2 mongosh --quiet --eval 'db.hello().isWritablePrimary'

# 3. START ROUTER AND REGISTER SHARDS (FIRST SETUP ONLY)
# ----------------------------------------------------
docker run -d --name q7-router \
  --network q7-shard-net \
  mongo:8.0 \
  mongos --configdb q7config/q7-config:27017 \
  --port 27017 --bind_ip_all

docker exec q7-router mongosh --quiet --eval '
sh.addShard("q7s1/q7-shard1:27017")
'

docker exec q7-router mongosh --quiet --eval '
sh.addShard("q7s2/q7-shard2:27017")
'

docker exec q7-router mongosh --quiet --eval '
db.adminCommand({ listShards: 1 })
'

# 4. CREATE COLLECTIONS AND ASSIGN KEY RANGES
# ------------------------------------------
# This is the corrected successful setup block. Earlier failed attempts using
# assert.commandWorked are intentionally omitted; check() replaces that helper.
# Run before inserting data. Balancer is stopped only in this dedicated test cluster.

docker exec q7-router mongosh --quiet --eval '
function check(result) {
  if (!result || result.ok !== 1) {
    printjson(result);
    throw new Error("Command failed; stop here.");
  }
  return result;
}

sh.stopBalancer();
var adminDB = db.getSiblingDB("admin");
var configDB = db.getSiblingDB("config");
var testDB = db.getSiblingDB("q7_sharded");

if (!configDB.databases.findOne({ _id: "q7_sharded" })) {
  check(adminDB.runCommand({
    enableSharding: "q7_sharded",
    primaryShard: "q7s1"
  }));
}

for (var name of ["balanced", "skewed"]) {
  var namespace = "q7_sharded." + name;
  if (!testDB.getCollectionNames().includes(name)) {
    check(testDB.createCollection(name));
  }
  testDB.getCollection(name).createIndex({ test_key: 1 });
  var metadata = configDB.collections.findOne({ _id: namespace });
  if (!metadata) {
    check(sh.shardCollection(namespace, { test_key: 1 }));
    metadata = configDB.collections.findOne({ _id: namespace });
  }
  var upperRange = configDB.chunks.findOne({
    uuid: metadata.uuid, "min.test_key": 50
  });
  if (!upperRange) {
    check(sh.splitAt(namespace, { test_key: 50 }));
  }
  var lowerRange = configDB.chunks.findOne({
    uuid: metadata.uuid, "max.test_key": 50
  });
  upperRange = configDB.chunks.findOne({
    uuid: metadata.uuid, "min.test_key": 50
  });
  if (!lowerRange || !upperRange) {
    throw new Error("Expected two key ranges; stop and inspect.");
  }
  if (lowerRange.shard !== "q7s1") {
    check(sh.moveChunk(namespace, { test_key: 0 }, "q7s1"));
  }
  if (upperRange.shard !== "q7s2") {
    check(sh.moveChunk(namespace, { test_key: 75 }, "q7s2"));
  }
  print("Prepared collection: " + name);
  printjson(configDB.chunks.find(
    { uuid: metadata.uuid },
    { _id: 0, min: 1, max: 1, shard: 1 }
  ).sort({ "min.test_key": 1 }).toArray());
}
'

# Expected: test_key < 50 on q7s1; test_key >= 50 on q7s2 for BOTH collections.
# Save output as Q7_shard_ranges.txt.

# 5. INSERT SYNTHETIC DATA (RUN ONCE; COLLECTIONS MUST BE EMPTY)
# -----------------------------------------------------------
docker exec q7-router mongosh --quiet --eval '
var testDB = db.getSiblingDB("q7_sharded");
if (testDB.balanced.countDocuments({}) !== 0 ||
    testDB.skewed.countDocuments({}) !== 0) {
  throw new Error("Collections already contain data. Stop to avoid duplicates.");
}
for (var start = 0; start < 400000; start += 5000) {
  var balancedBatch = [];
  var skewedBatch = [];
  for (var i = start; i < start + 5000; i++) {
    balancedBatch.push({ _id: i, test_key: i % 100, value: i % 1000 });
    skewedBatch.push({
      _id: i,
      test_key: i < 360000 ? 0 : 1 + (i % 99),
      value: i % 1000
    });
  }
  testDB.balanced.insertMany(balancedBatch);
  testDB.skewed.insertMany(skewedBatch);
  if ((start + 5000) % 100000 === 0) {
    print("Inserted per collection: " + (start + 5000));
  }
}
print("Finished inserting both datasets.");
'

# 6. VERIFY TOTALS, HOT KEY, AND PER-SHARD DISTRIBUTION
# --------------------------------------------------
docker exec q7-router mongosh --quiet --eval '
var testDB = db.getSiblingDB("q7_sharded");
printjson({
  balancedTotal: testDB.balanced.countDocuments({}),
  skewedTotal: testDB.skewed.countDocuments({}),
  balancedKeyZero: testDB.balanced.countDocuments({ test_key: 0 }),
  skewedKeyZero: testDB.skewed.countDocuments({ test_key: 0 })
});
'

# Expected totals: 400000 each; key 0: 4000 balanced, 360000 skewed.

docker exec q7-router mongosh --quiet --eval '
var testDB = db.getSiblingDB("q7_sharded");
for (var name of ["balanced", "skewed"]) {
  print("Collection: " + name);
  printjson(testDB.getCollection(name).aggregate([
    { $collStats: { count: {} } },
    { $project: { _id: 0, shard: 1, count: 1 } }
  ]).toArray());
}
'

# Observed distribution:
#               q7s1     q7s2
# balanced    200000   200000
# skewed      379800    20200
# Save as Q7_sharded_data_distribution.txt; screenshot Q7_sharded_distribution.png.

# 7. CAPTURE COMPLETE EXECUTION PLANS
# ----------------------------------
# Run from the folder where you want evidence files saved.
# The > redirects output into a file; no terminal output is expected.
# Existing files with these names will be overwritten; use new names for reruns.

docker exec q7-router mongosh --quiet --eval '
var testDB = db.getSiblingDB("q7_sharded");
var result = testDB.balanced.explain("executionStats").aggregate([
  { $group: {
      _id: "$test_key",
      record_count: { $sum: 1 },
      total_value: { $sum: "$value" }
  } }
]);
print(EJSON.stringify(result, null, 2));
' > Q7_sharded_balanced_explain.json

docker exec q7-router mongosh --quiet --eval '
var testDB = db.getSiblingDB("q7_sharded");
var result = testDB.skewed.explain("executionStats").aggregate([
  { $group: {
      _id: "$test_key",
      record_count: { $sum: 1 },
      total_value: { $sum: "$value" }
  } }
]);
print(EJSON.stringify(result, null, 2));
' > Q7_sharded_skewed_explain.json

# 8. REPEATED TIMINGS: WARM-UP + TEN ALTERNATING TRIALS PER DATASET
# --------------------------------------------------------------
docker exec q7-router mongosh --quiet --eval '
var testDB = db.getSiblingDB("q7_sharded");
var pipeline = [
  { $group: {
      _id: "$test_key",
      record_count: { $sum: 1 },
      total_value: { $sum: "$value" }
  } }
];
function measure(name) {
  var started = Date.now();
  var result = testDB.getCollection(name)
    .explain("executionStats").aggregate(pipeline);
  var commandMillis = Date.now() - started;
  var shardResults = {};
  for (var shardName of ["q7s1", "q7s2"]) {
    var stats = result.shards[shardName].executionStats;
    if (!stats.executionSuccess) {
      throw new Error("Shard execution failed.");
    }
    shardResults[shardName] = {
      millis: stats.executionTimeMillis,
      documentsExamined: stats.totalDocsExamined,
      groupsReturned: stats.nReturned
    };
  }
  return { explainCommandMillis: commandMillis, shards: shardResults };
}
measure("balanced");
measure("skewed");
var balancedRuns = [];
var skewedRuns = [];
for (var i = 0; i < 10; i++) {
  if (i % 2 === 0) {
    balancedRuns.push(measure("balanced"));
    skewedRuns.push(measure("skewed"));
  } else {
    skewedRuns.push(measure("skewed"));
    balancedRuns.push(measure("balanced"));
  }
}
function median(values) {
  var sorted = values.slice().sort((a, b) => a - b);
  return (sorted[4] + sorted[5]) / 2;
}
function summarize(runs) {
  return {
    medianExplainCommandMillis: median(runs.map(r => r.explainCommandMillis)),
    shard1MedianMillis: median(runs.map(r => r.shards.q7s1.millis)),
    shard2MedianMillis: median(runs.map(r => r.shards.q7s2.millis)),
    runs: runs
  };
}
print(EJSON.stringify({
  trialsPerDataset: 10,
  balanced: summarize(balancedRuns),
  skewed: summarize(skewedRuns)
}, null, 2));
' > Q7_sharded_repeated_timings.json

# 9. VIEW EVIDENCE FILES IN WINDOWS
# --------------------------------
# Run in the same WSL directory used for output:
explorer.exe .

# Open Q7_sharded_repeated_timings.json in an editor, collapse runs arrays, and
# capture the summary as Q7_sharded_timing_summary.png. Preserve the complete JSON.

# MEASUREMENT NOTES
# -----------------
# - Per-shard millis is Explain executionStats.executionTimeMillis.
# - explainCommandMillis is shell-side elapsed time for the complete Explain call;
#   it is not ordinary query latency and includes command overhead.
# - Use repeated medians, not sums of parallel shard times.
# - Balancer stayed stopped to preserve the experimental distribution.
# - This tests skew in the SHARD KEY under deliberately controlled range placement.
# - All processes share one laptop; results do not predict production performance.
# - No commands here delete containers, volumes, collections, or original evidence.
