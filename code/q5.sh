#!/usr/bin/env bash
# Q5 (pushdown): commands from the Phase 3 experiment.
# Run in WSL against bds-mongodb. Index already exists in your completed experiment.
# Review before running. New measurements may differ from original evidence.
set -euo pipefail

MONGO_CONTAINER="${MONGO_CONTAINER:-bds-mongodb}"

# ---------------------------------------------------------------
# 1. Verify storage engine and existing indexes
# ---------------------------------------------------------------
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
printjson(db.serverStatus().storageEngine);
printjson(db.getSiblingDB("project").statcast.getIndexes());
'

# ---------------------------------------------------------------
# 2. Unfiltered Explain, filtered Explain before indexing, then indexed Explain
# ---------------------------------------------------------------
# Original order preserved below. If a speed index already exists, the
# before-index measurement is SKIPPED, not mislabeled. No indexes are dropped.
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
var projectDB = db.getSiblingDB("project");
var baseline = [{ $group: { _id: "$pitch_type", pitch_count: { $sum: 1 } } }];
var filtered = [
  { $match: { release_speed: { $gte: 100 } } },
  { $group: { _id: "$pitch_type", pitch_count: { $sum: 1 } } }
];
function show(label, result) {
  print("=== " + label + " ===");
  print(EJSON.stringify(result, null, 2));
}
show("NO FILTER", projectDB.statcast.explain("executionStats").aggregate(baseline));
var hasSpeedIndex = projectDB.statcast.getIndexes().some(
  index => Object.prototype.hasOwnProperty.call(index.key, "release_speed")
);
if (!hasSpeedIndex) {
  show("FILTER BEFORE INDEX", projectDB.statcast.explain("executionStats").aggregate(filtered));
  projectDB.statcast.createIndex({ release_speed: 1 }, { name: "q5_release_speed" });
} else {
  print("Speed index already exists; original before-index condition cannot be replayed unchanged.");
}
var q5Indexed = projectDB.statcast.explain("executionStats").aggregate(filtered);
show("FILTER WITH INDEX: CHECK ACTUAL WINNING PLAN", q5Indexed);
print("=== COMPACT INDEXED OUTPUT ===");
print(EJSON.stringify({
  plan: q5Indexed.queryPlanner.winningPlan.queryPlan,
  executionTimeMillis: q5Indexed.executionStats.executionTimeMillis,
  totalDocsExamined: q5Indexed.executionStats.totalDocsExamined,
  totalKeysExamined: q5Indexed.executionStats.totalKeysExamined,
  groupsReturned: q5Indexed.executionStats.nReturned
}, null, 2));
'

# ---------------------------------------------------------------
# 3. Optional forced collection-scan control on an already indexed collection
# ---------------------------------------------------------------
# Set RUN_FORCED_SCAN=1 to execute this additional control.
# It is not an original before-index measurement. Documents examined != disk bytes.
if [[ "${RUN_FORCED_SCAN:-0}" == "1" ]]; then
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
var projectDB = db.getSiblingDB("project");
var result = projectDB.statcast.explain("executionStats").aggregate([
  { $match: { release_speed: { $gte: 100 } } },
  { $group: { _id: "$pitch_type", pitch_count: { $sum: 1 } } }
], { hint: { $natural: 1 } });
print("FORCED COLLSCAN CONTROL");
print(EJSON.stringify(result, null, 2));
'

fi
