#!/usr/bin/env bash
# Reproduces everything run for Q8 (caching / materialization) on the
# standalone node: page-cache runs -> cache sizing -> $out -> like-for-like
# timing -> staleness test. Run from the project folder.
set -euo pipefail

OLD_CONTAINER="f7003de28292"   # standalone mongo:8.0 (container name: "mongo")

# ---------------------------------------------------------------
# 1. WiredTiger page cache: same aggregation 3x, with cache counters
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  const stat = () => { const c = db.serverStatus().wiredTiger.cache;
    return { read: c["pages read into cache"], req: c["pages requested from the cache"] } };
  const run = () => { const s0 = stat();
    const e = db.statcast.explain("executionStats").aggregate(
      [{ $group: { _id: "$pitch_type", totalPitches: { $sum: 1 } } }]);
    const s1 = stat();
    print("ms:", e.executionStats.executionTimeMillis,
          " docs:", e.executionStats.totalDocsExamined,
          " pagesReadIntoCache:", s1.read - s0.read,
          " pagesRequested:", s1.req - s0.req) };
  run(); run(); run();
'

# ---------------------------------------------------------------
# 2. Cache size vs. data size
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  const w = db.serverStatus().wiredTiger.cache;
  print({ inCacheMB: w["bytes currently in the cache"] / 1e6,
          maxMB: w["maximum bytes configured"] / 1e6 });
  const st = db.statcast.stats();
  print("dataSizeMB:", st.size / 1e6, " storageMB:", st.storageSize / 1e6);
'

# ---------------------------------------------------------------
# 3. Explicit materialization with $out, then explain a find on it
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  db.statcast.aggregate([
    { $group: { _id: "$pitch_type", totalPitches: { $sum: 1 } } },
    { $out: "pitch_counts" }
  ]);
  printjson(db.pitch_counts.explain("executionStats").find())
'

# ---------------------------------------------------------------
# 4. Like-for-like timing: source vs. materialized
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  const src = db.statcast.explain("executionStats").aggregate(
    [{ $group: { _id: "$pitch_type", totalPitches: { $sum: 1 } } }]);
  const mat = db.pitch_counts.explain("executionStats").aggregate(
    [{ $group: { _id: "$_id", totalPitches: { $sum: "$totalPitches" } } }]);
  print("source ms:", src.executionStats.executionTimeMillis,
        " docs:", src.executionStats.totalDocsExamined);
  print("materialized ms:", mat.executionStats.executionTimeMillis,
        " docs:", mat.executionStats.totalDocsExamined);
'

# ---------------------------------------------------------------
# 5. Staleness test: $out is a snapshot, not a live cache
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  const before = db.pitch_counts.findOne({ _id: "FF" });
  db.statcast.insertOne({ pitch_type: "FF", _tmp: true });
  const after = db.pitch_counts.findOne({ _id: "FF" });
  printjson({ before, after });
  printjson(db.statcast.deleteOne({ _tmp: true }));
'
