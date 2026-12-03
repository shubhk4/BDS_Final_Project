#!/usr/bin/env bash
# Q10 (new features): B-tree secondary indexes + query planner, and the
# WiredTiger engine features (compression, journal, checkpoints, MVCC).
# Run from the project folder. Sections 1-3 use the standalone node
# section 4 needs the sharded cluster up.
set -euo pipefail

OLD_CONTAINER="f7003de28292"   # standalone mongo:8.0 (container name: "mongo")

# ---------------------------------------------------------------
# 1. B-tree index on disk + range scan with key bounds
#    (uses the existing compound index pitch_type_1_release_speed_1)
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  printjson(db.statcast.getIndexes().map(i => ({ name: i.name, key: i.key })));
  printjson(db.statcast.stats().indexSizes);
  const e = db.statcast.find({ pitch_type: "SL", release_speed: { $gt: 90 } })
                       .explain("executionStats");
  const ix = e.queryPlanner.winningPlan.inputStage;
  printjson({ stage: ix.stage, index: ix.indexName, keyPattern: ix.keyPattern,
              bounds: ix.indexBounds,
              keysExamined: e.executionStats.totalKeysExamined,
              docsExamined: e.executionStats.totalDocsExamined });
'

# ---------------------------------------------------------------
# 2. Before/after + covered query + planner choice
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  const shape = e => { let p = e.queryPlanner.winningPlan, s = [];
    while (p) { s.push(p.stage + (p.indexName ? "(" + p.indexName + ")" : "")); p = p.inputStage; }
    return s.join(" > "); };
  const show = (label, e) => print(label, "|", shape(e),
    "| keys:", e.executionStats.totalKeysExamined,
    "docs:", e.executionStats.totalDocsExamined,
    "ms:", e.executionStats.executionTimeMillis,
    "| rejected:", e.queryPlanner.rejectedPlans.length);
  const q = { pitch_type: "SL" };

  print("--- baseline: hinted COLLSCAN vs hinted index (2 runs each) ---");
  for (let i = 0; i < 2; i++)
    show("collscan (hinted)", db.statcast.find(q).hint({ $natural: 1 }).explain("executionStats"));
  for (let i = 0; i < 2; i++)
    show("index (hinted)   ", db.statcast.find(q).hint("pitch_type_1_release_speed_1").explain("executionStats"));

  print("--- covered query: answered from index keys, 0 documents read ---");
  show("covered          ", db.statcast.find(q, { _id: 0, pitch_type: 1 }).explain("executionStats"));

  print("--- planner choice between candidate indexes ---");
  const have = db.statcast.getIndexes().map(i => i.name);
  const made = [];
  if (!have.includes("pitch_type_1")) { db.statcast.createIndex({ pitch_type: 1 }); made.push({ pitch_type: 1 }); }
  if (!have.includes("release_speed_1")) { db.statcast.createIndex({ release_speed: 1 }); made.push({ release_speed: 1 }); }
  const q2 = { pitch_type: "SL", release_speed: { $gt: 90 } };
  show("planner (3 idx)  ", db.statcast.find(q2).explain("allPlansExecution"));
  for (let i = 0; i < 3; i++) db.statcast.find(q2).limit(1).toArray();   // real runs: warms plan cache, counts in $indexStats

  print("--- plan cache (stores the winning plan, not data) ---");
  db.statcast.aggregate([{ $planCacheStats: {} }]).forEach(c => {
    let p = c.cachedPlan, s = [];
    while (p) { s.push(p.stage + (p.indexName ? "(" + p.indexName + ")" : "")); p = p.inputStage; }
    print("planCacheKey:", c.planCacheKey, " isActive:", c.isActive, " plan:", s.join(" > "));
  });

  print("--- index usage (real queries count; explain runs do not) ---");
  db.statcast.aggregate([{ $indexStats: {} }]).forEach(i => print(i.name, "ops:", i.accesses.ops));

  made.forEach(k => db.statcast.dropIndex(k));   // clean up only what this run created
  print("dropped:", JSON.stringify(made));
'

# ---------------------------------------------------------------
# 3. WiredTiger inside mongod: compression, journal, checkpoints
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  const ss = db.serverStatus(), wt = ss.wiredTiger, st = db.statcast.stats();
  print("engine:", ss.storageEngine.name, "| persistent:", ss.storageEngine.persistent);
  print("compressor:", st.wiredTiger.creationString.match(/block_compressor=[^,]*/)[0],
        "| dataMB:", st.size / 1e6, " storageMB:", st.storageSize / 1e6,
        " ratio:", (st.size / st.storageSize).toFixed(1));
  print("journal  | log bytes written:", wt.log["log bytes written"],
        " log sync operations:", wt.log["log sync operations"]);
  print("checkpts | succeeded:", wt.checkpoint["total succeed number of checkpoints"],
        " failed:", wt.checkpoint["total failed number of checkpoints"],
        " bytes written:", wt["block-manager"]["bytes written for checkpoint"]);
'
docker exec "$OLD_CONTAINER" ls -la /data/db/journal
docker exec "$OLD_CONTAINER" sh -c \
  'ls -la --time-style=full-iso /data/db/WiredTiger.turtle; sleep 65; ls -la --time-style=full-iso /data/db/WiredTiger.turtle'

# ---------------------------------------------------------------
# 4. MVCC snapshot isolation (needs the sharded cluster: transactions
#    require a replica set). Uses a scratch collection and cleans up.
# ---------------------------------------------------------------
docker compose exec mongos mongosh --quiet --eval '
  const d = db.getSiblingDB("scratch"); d.t.drop(); d.t.insertOne({ _id: 1 });
  const s = db.getMongo().startSession();
  const t = s.getDatabase("scratch").t;
  s.startTransaction({ readConcern: { level: "snapshot" } });
  print("snapshot sees:", t.countDocuments({}));
  d.t.insertOne({ _id: 2 });   // committed write from outside the transaction
  print("snapshot still sees:", t.countDocuments({}), "| live read sees:", d.t.countDocuments({}));
  s.commitTransaction(); s.endSession(); d.t.drop();
'
