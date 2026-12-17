#!/bin/bash
# Run in an isolated Kafka image with the two agents and probe.sh mounted read-only.
set -euo pipefail
cd /tmp
trap 'rc=$?; if ((rc)); then tail -12 /tmp/b2.log; tail -6 /tmp/side.log; fi; echo rc=$rc' EXIT
export PATH="/opt/bitnami/kafka/bin:$PATH"
export KAFKA_HEAP_OPTS="-Xmx320m -Xms128m -XX:ActiveProcessorCount=3"
D=/var/run/kafka-health
mkdir -p "$D" /opt/m1
echo enforce >/opt/m1/mode
tr -d '\r' </work/probe.sh >/tmp/probe.sh
cid=$(kafka-storage.sh random-uuid | tail -1)
for i in 0 1 2; do
 port=$((9090+i))
 cat > /tmp/b$i.properties <<EOF
process.roles=broker,controller
node.id=$i
controller.quorum.voters=0@127.0.0.1:9100,1@127.0.0.1:9101,2@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:$port,CONTROLLER://127.0.0.1:$(( i==2 ? 9093 : 9100+i ))
advertised.listeners=PLAINTEXT://127.0.0.1:$port
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
log.dirs=/tmp/data$i
num.partitions=1
min.insync.replicas=2
auto.create.topics.enable=false
EOF
 kafka-storage.sh format -t "$cid" -c /tmp/b$i.properties
 opts=""
 if [ $i = 2 ]; then opts="-javaagent:/work/stall.jar -javaagent:/work/current.jar"; fi
 KAFKA_OPTS="$opts" kafka-server-start.sh /tmp/b$i.properties >/tmp/b$i.log 2>&1 &
done
sleep 6
topic(){ kafka-topics.sh --bootstrap-server 127.0.0.1:9092 "$@"; }
for name in exec control;do
 topic --create --topic health-validation-$name --replica-assignment 2:0:1 --config min.insync.replicas=3
done
topic --describe
target(){ echo "health-validation-$1" >"$D/target.tmp"; mv "$D/target.tmp" "$D/target"; }
target exec
M1_BROKER_ID=2 java -Xmx80m -cp '/work/current.jar:/opt/bitnami/kafka/libs/*' lab.m1.Sidecar >/tmp/side.log 2>&1 &
waitfor(){
 for n in $(seq 1 36); do
  if grep -qx "topic=health-validation-$1" "$D/decision" 2>/dev/null && grep -qx "$2" "$D/decision"; then return;fi
  sleep 0.5
 done
 echo "did not observe $1 $2";return 1
}
check(){
 r=0; l=0
 bash /tmp/probe.sh ready || r=$?
 bash /tmp/probe.sh live || l=$?
 echo "TEST $1 rp=$r lp=$l"
 grep -E '^(time|ready|.*Fault|.*Missing|.*Pending|exec|isr|disk|writeRole|recovery|round|topic)=' "$D/decision" | sort | xargs
 test "$r,$l" = "$2,$3"
}

for stage in exec control; do
 target "$stage"
 waitfor "$stage" ready=true
 check "$stage-normal" 0 0
 echo "health-validation-$stage execution_enter $(($(date +%s%3N)+20000)) 12000 1" >/tmp/health-validation-stall
 n=0
 if [ "$stage" = exec ];then n=3;fi
 echo "RETRIES $n"
 id=$(cat /proc/sys/kernel/random/uuid)
 (echo "$id:hello" | kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic "health-validation-$stage" \
   --property parse.key=true --property key.separator=: --producer-property client.id=health-validation-workload \
   --producer-property acks=all --producer-property retries=$n --producer-property enable.idempotence=false \
   --producer-property request.timeout.ms=1000 --producer-property delivery.timeout.ms=15000 --sync) &
 producer=$!
 for i in $(seq 1 30);do grep -q "health-validation-$stage.*stall_enter" /tmp/b2.log && break; sleep 0.5; done
 sleep 6
 # A retry must have appended the same key while the original call is still held.
 # Otherwise a successful probe assertion would not exercise the original bug.
 awk -v id="$id" -v retries="$n" '
   $1=="HEALTH_STALL" && $5==id {
     if ($4=="stall_enter") held=1
     if ($4=="execution_enter" && held) repeated=1
     if ($4=="append_complete" && held) appended=1
     if ($4=="stall_release") held=0
   }
   END {exit !(held && (retries ? repeated && appended : !repeated && !appended))}
 ' /tmp/b2.log
 grep -qx "execPending=$id" "$D/decision"
 grep -qx "execFault=2" "$D/decision"
 check "$stage-6s" 1 1
 # The no-retry control is expected to hit its client timeout.
 if [ "$n" = 0 ]; then wait "$producer" || true; else wait "$producer"; fi
 sleep 8
 waitfor "$stage" ready=true
 grep -q "stall_release.*$id" /tmp/b2.log
 check "$stage-recovered" 0 0
done
grep HEALTH_STALL /tmp/b2.log
grep M1_ROUND /tmp/side.log
