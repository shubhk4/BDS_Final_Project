#!/usr/bin/env bash
# Join strategy tests for MongoDB ($lookup), as run in this project.
#   Part A: standalone node  -> shows the join ALGORITHM choice (EQ_LOOKUP strategy)
#   Part B: sharded cluster  -> shows WHERE the join runs (no broadcast / shuffle step)
set -euo pipefail

STANDALONE="f7003de28292"        # old standalone mongo:8.0 (port 27017)
MONGOS="project-mongos-1"        # sharded cluster router (host port 27018)

# ---------------------------------------------------------------
# Part A: standalone node (prompt shows "project>", no [direct: mongos])
# ---------------------------------------------------------------
docker exec -i "$STANDALONE" mongosh --quiet project <<'EOF'

// Small lookup table: one row per distinct pitch_type (19 rows)
db.pitch_types.drop();
db.statcast.aggregate([
  { $group: { _id: "$pitch_type" } },
  { $project: { _id: 0, pitch_type: "$_id",
      label: { $concat: ["type_", { $toString: { $ifNull: ["$_id", "none"] } }] } } },
  { $out: "pitch_types" }
]);
print("pitch_types rows:", db.pitch_types.countDocuments());   // expect 19

// The join: big table (statcast) -> small table (pitch_types)
const pipe = [
  { $limit: 200000 },
  { $lookup: { from: "pitch_types", localField: "pitch_type",
               foreignField: "pitch_type", as: "pt" } }
];

// Prints the EQ_LOOKUP stage (with its strategy) and key counters
const show = (label, opts) => {
  const e = db.statcast.explain("executionStats").aggregate(pipe, opts);
  const w = e.queryPlanner.winningPlan;
  print("=== " + label);
  printjson(w.queryPlan ?? w);
  print("ms:", e.executionStats.executionTimeMillis,
        " keys:", e.executionStats.totalKeysExamined,
        " docs:", e.executionStats.totalDocsExamined);
};

// A1: no index, disk use off  -> expect NestedLoopJoin (4,000,000 docs)
show("A1: no index, allowDiskUse false", { allowDiskUse: false });

// A2: no index, disk use on   -> expect HashJoin (200,019 docs)
show("A2: no index, allowDiskUse true", { allowDiskUse: true });

// A3: index on foreign field  -> expect IndexedLoopJoin (200,000 keys, 400,000 docs)
db.pitch_types.createIndex({ pitch_type: 1 });
show("A3: with index, allowDiskUse true", { allowDiskUse: true });

// Cleanup so the script can be re-run from a clean state
db.pitch_types.dropIndex("pitch_type_1");
EOF

# ---------------------------------------------------------------
# Part B: sharded cluster via mongos (prompt shows "[direct: mongos]")
# ---------------------------------------------------------------
docker exec -i "$MONGOS" mongosh --quiet project <<'EOF'

// Same small table, created on the sharded cluster (stays unsharded)
db.pitch_types.drop();
db.statcast.aggregate([
  { $group: { _id: "$pitch_type" } },
  { $project: { _id: 0, pitch_type: "$_id",
      label: { $concat: ["type_", { $toString: { $ifNull: ["$_id", "none"] } }] } } },
  { $out: "pitch_types" }
]);
print("pitch_types rows:", db.pitch_types.countDocuments());   // expect 19

const pipe = [
  { $limit: 200000 },
  { $lookup: { from: "pitch_types", localField: "pitch_type",
               foreignField: "pitch_type", as: "pt" } }
];

const e = db.statcast.explain("executionStats").aggregate(pipe, { allowDiskUse: true });

// Where does the join run?
print("mergeType:", e.mergeType, " mergeShardId:", e.mergeShardId);

// shardsPart = work on each shard; mergerPart = work after the merge
// Expect: shardsPart = [$limit]; mergerPart = $mergeCursors, $limit, $lookup
print("--- splitPipeline.shardsPart");
printjson(e.splitPipeline.shardsPart);
print("--- splitPipeline.mergerPart (stage names)");
printjson(e.splitPipeline.mergerPart.map(s => Object.keys(s)[0]));

// No shard should use the slot-based join (expect null for both)
print("EQ_LOOKUP matches:", JSON.stringify(e).match(/EQ_LOOKUP/g));
print("strategy matches: ", JSON.stringify(e).match(/"strategy":"\w+"/g));

// Which shard holds the unsharded pitch_types (explains mergeShardId)?
printjson(db.getSiblingDB("config").databases.find({ _id: "project" }).toArray());
EOF
