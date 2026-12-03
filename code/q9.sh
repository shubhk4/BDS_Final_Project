#!/usr/bin/env bash
# Q9 (PACELC): commands from the Phase 3 experiment.
# Run in WSL. Separate q9-* replica set; original Statcast is unchanged.
# Review before running. New measurements may differ from original evidence.
set -euo pipefail

# Setup already completed: default MODE=measure reuses the existing replica set.
# First-time setup only: MODE=setup bash q9.sh
# Majority-loss experiment: MODE=outage bash q9.sh
# Normal-operation latency experiment: MODE=latency bash q9.sh
# Full existing-cluster experiment: bash q9.sh

MONGO_CONTAINER="${MONGO_CONTAINER:-bds-mongodb}"
MODE="${MODE:-measure}"

# ---------------------------------------------------------------
# 1. Verify original standalone topology (optional)
# ---------------------------------------------------------------
if [[ "${CHECK_STANDALONE:-0}" == "1" ]]; then
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
print(EJSON.stringify(db.adminCommand({ hello: 1 }), null, 2));
try { printjson(db.adminCommand({ replSetGetStatus: 1 })); }
catch (err) { printjson({code:err.code, codeName:err.codeName, message:err.message}); }
'

fi

# ---------------------------------------------------------------
# 2. First-time setup only: three-member replica set
# ---------------------------------------------------------------
if [[ "$MODE" == "setup" ]]; then
docker network create q9-net

docker run -d --name q9-mongo1 --network q9-net mongo:8.0 --replSet q9rs --bind_ip_all

docker run -d --name q9-mongo2 --network q9-net mongo:8.0 --replSet q9rs --bind_ip_all

docker run -d --name q9-mongo3 --network q9-net mongo:8.0 --replSet q9rs --bind_ip_all

docker exec q9-mongo1 mongosh --quiet --eval 'rs.initiate({_id:"q9rs",members:[{_id:0,host:"q9-mongo1:27017"},{_id:1,host:"q9-mongo2:27017"},{_id:2,host:"q9-mongo3:27017"}]})'
# Wait until one primary and two secondaries appear.
docker exec q9-mongo1 mongosh --quiet --eval 'rs.status().members.map(m => ({name:m.name,state:m.stateStr}))'
exit 0
fi

# ---------------------------------------------------------------
# 3. Verify healthy replica set and identify primary
# ---------------------------------------------------------------
docker exec q9-mongo1 mongosh --quiet --eval 'rs.status().members.map(m => ({name:m.name,state:m.stateStr}))'

PRIMARY=$(docker exec q9-mongo1 mongosh --quiet --eval 'var p=db.hello().primary; if(!p){throw new Error("No primary elected");} print(p.split(":")[0]);')
case "$PRIMARY" in
  q9-mongo1|q9-mongo2|q9-mongo3) ;;
  *) echo "Unexpected primary: $PRIMARY" >&2; exit 1 ;;
esac
# Original run used q9-mongo1 as primary. Detect it on reruns after elections.
SECONDARIES=()
for member in q9-mongo1 q9-mongo2 q9-mongo3; do
  [[ "$member" == "$PRIMARY" ]] || SECONDARIES+=("$member")
done
# Readiness check: one PRIMARY, two healthy SECONDARY members.
wait_healthy() {
  for attempt in {1..30}; do
    if docker exec q9-mongo1 mongosh --quiet --eval '
      var s=rs.status();
      if(s.members.filter(m=>m.stateStr==="PRIMARY" && m.health===1).length!==1 ||
         s.members.filter(m=>m.stateStr==="SECONDARY" && m.health===1).length!==2){quit(2);}
    ' >/dev/null 2>&1; then return 0; fi
    sleep 2
  done
  echo "Replica set not healthy yet; inspect status before continuing." >&2
  return 1
}
wait_healthy

# ---------------------------------------------------------------
# 4. Healthy majority write, then majority-loss test
# ---------------------------------------------------------------
if [[ "$MODE" == "measure" || "$MODE" == "outage" ]]; then
docker exec "$PRIMARY" mongosh --quiet --eval '
var testDB=db.getSiblingDB("q9_test");
var started=Date.now();
var result=testDB.runCommand({insert:"checks",documents:[{label:"all_members_available",createdAt:new Date()}],writeConcern:{w:"majority",wtimeout:5000}});
printjson({elapsedMillis:Date.now()-started,result:result});
'

# NEW rerun safeguard: restore stopped members if the script exits early.
restore_members() { docker start "${SECONDARIES[@]}" >/dev/null; }
trap restore_members EXIT
docker stop "${SECONDARIES[@]}"
docker exec "$PRIMARY" mongosh --quiet --eval '
var testDB=db.getSiblingDB("q9_test");
var started=Date.now();
try {
 var result=testDB.runCommand({insert:"checks",documents:[{label:"majority_unavailable",createdAt:new Date()}],writeConcern:{w:"majority",wtimeout:5000},maxTimeMS:7000});
 printjson({elapsedMillis:Date.now()-started,result:result});
} catch(err) {
 printjson({elapsedMillis:Date.now()-started,code:err.code,codeName:err.codeName,message:err.message});
}
'

restore_members
trap - EXIT
wait_healthy
docker exec q9-mongo1 mongosh --quiet --eval 'rs.status().members.map(m => ({name:m.name,state:m.stateStr}))'
fi

# ---------------------------------------------------------------
# 5. Normal-operation timing: w:1 vs majority, journaling enabled
# ---------------------------------------------------------------
if [[ "$MODE" == "measure" || "$MODE" == "latency" ]]; then
PRIMARY=$(docker exec q9-mongo1 mongosh --quiet --eval 'print(db.hello().primary.split(":")[0]);')
docker exec "$PRIMARY" mongosh --quiet --eval '
var testDB=db.getSiblingDB("q9_test");
function measureWrite(w) {
 var started=Date.now();
 var result=testDB.runCommand({insert:"latency_checks",documents:[{value:1,createdAt:new Date()}],writeConcern:{w:w,j:true,wtimeout:5000}});
 var elapsed=Date.now()-started;
 if(result.ok!==1 || result.writeConcernError || result.writeErrors) {
  printjson(result); throw new Error("Write failed; stop interpreting timing results.");
 }
 return elapsed;
}
for(var i=0;i<5;i++){measureWrite(1);measureWrite("majority");}
var primaryTimes=[],majorityTimes=[];
for(var i=0;i<20;i++){
 if(i%2===0){primaryTimes.push(measureWrite(1));majorityTimes.push(measureWrite("majority"));}
 else{majorityTimes.push(measureWrite("majority"));primaryTimes.push(measureWrite(1));}
}
function median(values){var sorted=values.slice().sort((a,b)=>a-b);return (sorted[9]+sorted[10])/2;}
printjson({settings:{journal:true,trialsPerConfiguration:20},primaryAcknowledgment:{timesMillis:primaryTimes,medianMillis:median(primaryTimes)},majorityAcknowledgment:{timesMillis:majorityTimes,medianMillis:median(majorityTimes)}});
'
fi

# Outages are not a network-partition simulation. Rejection time is not write
# latency. Write acknowledgment settings alone do not prove full consistency.
