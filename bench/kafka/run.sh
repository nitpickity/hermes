#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
root="$PWD/target/kafka-bench"
mkdir -p "$root"
if [[ -z ${JAVA_HOME:-} && -d /opt/homebrew/opt/openjdk@21 ]]; then
  export JAVA_HOME=/opt/homebrew/opt/openjdk@21
fi
export PATH="${JAVA_HOME:-/usr}/bin:$PATH"
kafka="$root/kafka_2.13-4.4.0"
if [[ ! -d $kafka ]]; then
  if [[ ! -f $root/kafka.tgz ]]; then
    curl -fsSL https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz -o "$root/kafka.tgz"
  fi
  echo "f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb  $root/kafka.tgz" | shasum -a 512 -c -
  tar xzf "$root/kafka.tgz" -C "$root"
fi
javac -proc:none -cp "$kafka/libs/*" -d "$root" bench/kafka/Load.java bench/envelope/Hermes.java bench/envelope/Trace.java
run=$(mktemp -d "$root/run.XXXXXXXX")
export LOG_DIR="$run/logs" KAFKA_HEAP_OPTS='-Xms2g -Xmx2g'
cleanup() {
  if [[ -n ${pid:-} ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" || true
  fi
  if [[ -f $run/logs/log-cleaner.log ]]; then
    grep "size reduction" "$run/logs/log-cleaner.log" | tail -3 || true
  fi
  rm -rf "$run/data"
  echo "Logs: $run"
}
trap cleanup EXIT
cat > "$run/server.properties" <<CONF
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$run/data
num.network.threads=4
num.io.threads=8
socket.send.buffer.bytes=1048576
socket.receive.buffer.bytes=1048576
auto.create.topics.enable=false
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.cleaner.enable=true
log.cleaner.backoff.ms=500
log.cleaner.dedupe.buffer.size=268435456
CONF
"$kafka/bin/kafka-storage.sh" format --standalone -t "$("$kafka/bin/kafka-storage.sh" random-uuid)" -c "$run/server.properties"
"$kafka/bin/kafka-server-start.sh" "$run/server.properties" > "$run/broker.log" 2>&1 &
pid=$!
for i in {1..120}; do
  if grep -q 'Kafka Server started' "$run/broker.log"; then break; fi
  if ! kill -0 "$pid" || [[ $i == 120 ]]; then tail -30 "$run/broker.log"; exit 1; fi
  sleep 0.25
done
java -Xms4g -Xmx8g -XX:+UseG1GC -cp "$root:$kafka/libs/*" Load "$@" | tee "$run/results.txt"
