#!/usr/bin/env bash
# Reproduces everything run so far: standalone explain -> sharded cluster
# -> data copy -> sharded explain. Run from the project folder.
set -euo pipefail

OLD_CONTAINER="f7003de28292"   # old standalone mongo:8.0 (container name: "mongo")

# ---------------------------------------------------------------
# 0. Baseline explain on the standalone node (port 27017)
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongosh --quiet project --eval '
  db.statcast.explain("executionStats").aggregate([
    { $group: { _id: "$pitch_type", totalPitches: { $sum: 1 } } }
  ])
'

# ---------------------------------------------------------------
# 1. docker-compose.yml: config server, 2 shards, mongos router
# ---------------------------------------------------------------
cat > docker-compose.yml <<'EOF'
services:
  cfg:
    image: mongo:8.0
    command: mongod --configsvr --replSet cfgrs --port 27017 --bind_ip_all
  shard1:
    image: mongo:8.0
    command: mongod --shardsvr --replSet shard1rs --port 27017 --bind_ip_all
  shard2:
    image: mongo:8.0
    command: mongod --shardsvr --replSet shard2rs --port 27017 --bind_ip_all
  mongos:
    image: mongo:8.0
    command: mongos --configdb cfgrs/cfg:27017 --bind_ip_all --port 27017
    ports:
      - "27018:27017"
    depends_on: [cfg, shard1, shard2]
EOF

# ---------------------------------------------------------------
# 2. Start config server + shards, initiate replica sets
#    (rs.initiate was initially skipped, which caused the
#     ECONNREFUSED / FailedToSatisfyReadPreference errors)
# ---------------------------------------------------------------
docker compose up -d cfg shard1 shard2
sleep 5

docker compose exec cfg    mongosh --quiet --eval 'rs.initiate({_id:"cfgrs",configsvr:true,members:[{_id:0,host:"cfg:27017"}]})'
docker compose exec shard1 mongosh --quiet --eval 'rs.initiate({_id:"shard1rs",members:[{_id:0,host:"shard1:27017"}]})'
docker compose exec shard2 mongosh --quiet --eval 'rs.initiate({_id:"shard2rs",members:[{_id:0,host:"shard2:27017"}]})'

# Check each is PRIMARY (expect [ 'PRIMARY' ] three times)
sleep 10
for s in cfg shard1 shard2; do
  docker compose exec "$s" mongosh --quiet --eval 'rs.status().members.map(m => m.stateStr)'
done

# ---------------------------------------------------------------
# 3. Start mongos, add shards, shard the (empty) collection
# ---------------------------------------------------------------
docker compose up -d mongos
docker compose restart mongos
sleep 5

docker compose exec mongos mongosh --eval '
  sh.addShard("shard1rs/shard1:27017");
  sh.addShard("shard2rs/shard2:27017");
  sh.shardCollection("project.statcast", { _id: "hashed" });
'

# ---------------------------------------------------------------
# 4. Copy data: old standalone -> sharded cluster (streamed, no temp file)
# ---------------------------------------------------------------
docker exec "$OLD_CONTAINER" mongodump --db project --collection statcast --archive | \
docker exec -i project-mongos-1 mongorestore --archive

# ---------------------------------------------------------------
# 5. Verify: count should be 4,616,940, split across both shards
# ---------------------------------------------------------------
docker compose exec mongos mongosh --quiet --eval '
  db = db.getSiblingDB("project");
  print("count:", db.statcast.countDocuments());
  db.statcast.getShardDistribution();
'

# ---------------------------------------------------------------
# 6. Sharded explain: look for splitPipeline, mergeType, shards
# ---------------------------------------------------------------
docker compose exec mongos mongosh --quiet project --eval '
  db.statcast.explain("executionStats").aggregate([
    { $group: { _id: "$pitch_type", totalPitches: { $sum: 1 } } }
  ])
'
