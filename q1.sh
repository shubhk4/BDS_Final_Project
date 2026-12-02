#!/usr/bin/env bash
# Q1 (scope): commands from the Phase 3 experiment.
# Run in WSL against your original standalone container bds-mongodb.
# Review before running. New measurements may differ from original evidence.
set -euo pipefail

MONGO_CONTAINER="${MONGO_CONTAINER:-bds-mongodb}"

# ---------------------------------------------------------------
# 1. Filtering: FF pitches at least 95 mph, limited to 10 results
# ---------------------------------------------------------------
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
var projectDB = db.getSiblingDB("project");
printjson(projectDB.statcast.find(
  { pitch_type: "FF", release_speed: { $gte: 95 } },
  { _id: 0, pitch_type: 1, release_speed: 1, game_date: 1 }
).limit(10).toArray());
'

# ---------------------------------------------------------------
# 2. Aggregation: average valid release speed by pitch type
# ---------------------------------------------------------------
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
var projectDB = db.getSiblingDB("project");
printjson(projectDB.statcast.aggregate([
  { $match: { release_speed: { $type: "number" },
              pitch_type: { $type: "string", $ne: "" } } },
  { $group: { _id: "$pitch_type", pitch_count: { $sum: 1 },
              average_speed: { $avg: "$release_speed" } } },
  { $match: { pitch_count: { $gte: 1000 } } },
  { $sort: { average_speed: -1 } }
]).toArray());
'

# ---------------------------------------------------------------
# 3. Verify the manually created pitch-type reference
# ---------------------------------------------------------------
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
printjson(db.getSiblingDB("project").pitch_types.find({ _id: "FF" }).toArray());
'

# If missing, the original reference document was:
# { _id: "FF", pitch_name: "Four-seam fastball" }
# Create it separately before interpreting a join with an empty result array.

# ---------------------------------------------------------------
# 4. Join five pitches to their reference name using $lookup
# ---------------------------------------------------------------
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
var projectDB = db.getSiblingDB("project");
printjson(projectDB.statcast.aggregate([
  { $match: { pitch_type: "FF" } },
  { $limit: 5 },
  { $lookup: { from: "pitch_types", localField: "pitch_type",
               foreignField: "_id", as: "pitch_details" } },
  { $project: { _id: 0, game_pk: 1, pitch_type: 1,
                release_speed: 1, pitch_details: 1 } }
]).toArray());
'

# Save query/results for Q1_filter, Q1_aggregation and Q1_join.
