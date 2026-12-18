#!/usr/bin/env bash
# Control the systems under test (SUTs) used by the StreamViz probe campaign.
#
#   ./sutctl.sh start [etcd|nats|kafka|redis|all]
#   ./sutctl.sh stop  [etcd|nats|kafka|redis|all]
#   ./sutctl.sh status
#
# Clusters are bound to $BIND so that the probe host can reach them; the packaged
# systemd units (which bind to loopback) are stopped first.  Data, configs and logs
# live under /opt/suts/{data,conf,log}.
set -u

ROOT=/opt/suts
BIND=${BIND:-172.17.19.239}
DATA=$ROOT/data
CONF=$ROOT/conf
LOG=$ROOT/log
KAFKA_HOME=$ROOT/kafka
NATS_BIN=$(command -v nats-server || echo /usr/sbin/nats-server)
ETCD_BIN=$(command -v etcd || echo /usr/bin/etcd)
REDIS_BIN=$(command -v redis-server || echo /usr/bin/redis-server)

mkdir -p "$DATA" "$CONF" "$LOG"

wait_port() { # host port seconds
  local end=$((SECONDS + $3))
  while [ $SECONDS -lt $end ]; do
    (exec 3<>/dev/tcp/$1/$2) 2>/dev/null && { exec 3<&- 3>&- ; return 0; }
    sleep 0.2
  done
  return 1
}

# ---------------------------------------------------------------- etcd -------
etcd_pids() { ls "$DATA/etcd"/n*.pid 2>/dev/null; }

start_etcd() {
  local nodes=("n1 2379 2380" "n2 22379 22380" "n3 32379 32380")
  local cluster="n1=http://$BIND:2380,n2=http://$BIND:22380,n3=http://$BIND:32380"
  for spec in "${nodes[@]}"; do
    set -- $spec
    local name=$1 cp=$2 pp=$3
    mkdir -p "$DATA/etcd/$name"
    nohup "$ETCD_BIN" --name "$name" --data-dir "$DATA/etcd/$name" \
      --listen-client-urls "http://$BIND:$cp" --advertise-client-urls "http://$BIND:$cp" \
      --listen-peer-urls "http://$BIND:$pp" --initial-advertise-peer-urls "http://$BIND:$pp" \
      --initial-cluster "$cluster" --initial-cluster-token svprobe \
      --initial-cluster-state new --logger=zap --log-level warn \
      > "$LOG/etcd-$name.log" 2>&1 &
    echo $! > "$DATA/etcd/$name.pid"
  done
  wait_port $BIND 2379 30 && echo "etcd: up on $BIND:2379"
}

stop_etcd() {
  pkill -f "etcd --name n[123] --data-dir $DATA/etcd" 2>/dev/null
  rm -f "$DATA/etcd"/*.pid
  echo "etcd: stopped"
}

# ---------------------------------------------------------------- nats -------
start_nats() {
  local nodes=("n1 4222 6222 8222" "n2 4223 6223 8223" "n3 4224 6224 8224")
  for spec in "${nodes[@]}"; do
    set -- $spec
    local name=$1 cp=$2 cl=$3 mp=$4
    mkdir -p "$DATA/nats/$name"
    local routes="nats://$BIND:6222,nats://$BIND:6223,nats://$BIND:6224"
    nohup "$NATS_BIN" -js -sd "$DATA/nats/$name" -p "$cp" -m "$mp" \
      --server_name "$name" --cluster_name svprobe \
      --cluster "nats://$BIND:$cl" --routes "$routes" \
      > "$LOG/nats-$name.log" 2>&1 &
    echo $! > "$DATA/nats/$name.pid"
  done
  wait_port $BIND 4222 30 && echo "nats: up on $BIND:4222"
}

stop_nats() {
  pkill -f "nats-server -js -sd $DATA/nats" 2>/dev/null
  rm -f "$DATA/nats"/*.pid
  echo "nats: stopped"
}

# --------------------------------------------------------------- kafka -------
kafka_conf() { # node id broker_port controller_port
  local n=$1 bp=$2 cp=$3
  local f="$CONF/kafka/k$n.properties"
  mkdir -p "$CONF/kafka"
  cat > "$f" <<EOF
process.roles=broker,controller
node.id=$n
controller.quorum.voters=1@$BIND:19095,2@$BIND:19096,3@$BIND:19097
listeners=PLAINTEXT://$BIND:$bp,CONTROLLER://$BIND:$cp
advertised.listeners=PLAINTEXT://$BIND:$bp
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs=$DATA/kafka/k$n
num.partitions=3
default.replication.factor=3
min.insync.replicas=1
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=1
auto.create.topics.enable=true
group.initial.rebalance.delay.ms=0
replica.fetch.wait.max.ms=20
EOF
  echo "$f"
}

start_kafka() {
  mkdir -p "$DATA/kafka"
  if [ ! -f "$DATA/kafka/.cluster-id" ]; then
    "$KAFKA_HOME/bin/kafka-storage.sh" random-uuid > "$DATA/kafka/.cluster-id"
  fi
  local cid
  cid=$(cat "$DATA/kafka/.cluster-id")
  local nodes=("1 19092 19095" "2 19093 19096" "3 19094 19097")
  for spec in "${nodes[@]}"; do
    set -- $spec
    local n=$1 bp=$2 cp=$3
    mkdir -p "$DATA/kafka/k$n"
    local f
    f=$(kafka_conf "$n" "$bp" "$cp")
    if [ ! -f "$DATA/kafka/k$n/meta.properties" ]; then
      "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$cid" -c "$f" > "$LOG/kafka-format-$n.log" 2>&1
    fi
    KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$f" \
      > "$LOG/kafka-k$n.log" 2>&1 &
    echo $! > "$DATA/kafka/k$n.pid"
  done
  wait_port $BIND 19092 90 && echo "kafka: broker 1 up on $BIND:19092"
}

stop_kafka() {
  pkill -f "kafka.Kafka $CONF/kafka" 2>/dev/null
  pkill -f "kafka-server-start.sh $CONF/kafka" 2>/dev/null
  rm -f "$DATA/kafka"/*.pid
  echo "kafka: stopped"
}

# --------------------------------------------------------------- redis -------
start_redis() {
  mkdir -p "$DATA/redis"
  cat > "$CONF/redis.conf" <<EOF
bind $BIND
port 6379
protected-mode no
save ""
appendonly no
maxmemory 0
maxclients 10000
tcp-backlog 4096
EOF
  nohup "$REDIS_BIN" "$CONF/redis.conf" > "$LOG/redis.log" 2>&1 &
  echo $! > "$DATA/redis/redis.pid"
  wait_port $BIND 6379 20 && echo "redis: up on $BIND:6379"
}

stop_redis() {
  [ -f "$DATA/redis/redis.pid" ] && kill "$(cat "$DATA/redis/redis.pid")" 2>/dev/null
  pkill -f "redis-server.*$BIND:6379" 2>/dev/null
  pkill -f "redis-server $CONF/redis.conf" 2>/dev/null
  rm -f "$DATA/redis/redis.pid"
  echo "redis: stopped"
}

# ------------------------------------------------------------- rabbitmq ------
start_amqp() {
  mkdir -p "$DATA/rabbitmq"
  if ! wait_port $BIND 5672 1; then
    nohup rabbitmq-server > "$LOG/rabbitmq.log" 2>&1 &
    echo $! > "$DATA/rabbitmq/boot.pid"
  fi
  wait_port $BIND 5672 90 || { echo "rabbitmq: did not come up, see $LOG/rabbitmq.log"; return 1; }
  # A non-guest user is reachable from other hosts; guest is loopback-only.
  rabbitmqctl -q add_user svprobe svprobe >/dev/null 2>&1 || true
  rabbitmqctl -q set_user_tags svprobe administrator >/dev/null 2>&1 || true
  rabbitmqctl -q set_permissions -p / svprobe ".*" ".*" ".*" >/dev/null 2>&1 || true
  echo "rabbitmq: up on $BIND:5672 (user svprobe)"
}

stop_amqp() {
  rabbitmqctl -q stop >/dev/null 2>&1 || pkill -f beam.smp 2>/dev/null
  echo "rabbitmq: stopped"
}

# ---------------------------------------------------------------- mqtt -------
start_mqtt() {
  local bin
  bin=$(command -v mosquitto || echo /usr/sbin/mosquitto)
  cat > "$CONF/mosquitto.conf" <<EOF
listener 1883 $BIND
allow_anonymous true
persistence false
max_queued_messages 1000
max_inflight_messages 20
log_dest file $LOG/mosquitto.log
log_type error
log_type warning
EOF
  nohup "$bin" -c "$CONF/mosquitto.conf" > "$LOG/mosquitto-stdout.log" 2>&1 &
  echo $! > "$DATA/mqtt.pid"
  wait_port $BIND 1883 20 && echo "mqtt: up on $BIND:1883 (anonymous, defaults for queue/inflight)"
}

stop_mqtt() {
  [ -f "$DATA/mqtt.pid" ] && kill "$(cat "$DATA/mqtt.pid")" 2>/dev/null
  pkill -f "mosquitto -c $CONF/mosquitto.conf" 2>/dev/null
  rm -f "$DATA/mqtt.pid"
  echo "mqtt: stopped"
}

# ------------------------------------------------------------- rocketmq ------
RMQ_HOME=$ROOT/rocketmq
start_rmq() {
  mkdir -p "$DATA/rocketmq/store" "$DATA/rocketmq/logs"
  cat > "$CONF/rmq-broker.conf" <<EOF
brokerClusterName=svprobe
brokerName=broker-a
brokerId=0
brokerIP1=$BIND
namesrvAddr=$BIND:9876
listenPort=10911
autoCreateTopicEnable=true
autoCreateSubscriptionGroup=true
storePathRootDir=$DATA/rocketmq/store
storePathCommitLog=$DATA/rocketmq/store/commitlog
mapedFileSizeCommitLog=134217728
diskMaxUsedSpaceRatio=88
EOF
  if ! wait_port $BIND 9876 1; then
    nohup "$RMQ_HOME/bin/mqnamesrv" > "$LOG/rmq-namesrv.log" 2>&1 &
    echo $! > "$DATA/rocketmq/namesrv.pid"
  fi
  wait_port $BIND 9876 60 || { echo "rocketmq: namesrv did not start"; return 1; }
  if ! wait_port $BIND 10911 1; then
    nohup "$RMQ_HOME/bin/mqbroker" -c "$CONF/rmq-broker.conf" > "$LOG/rmq-broker.log" 2>&1 &
    echo $! > "$DATA/rocketmq/broker.pid"
  fi
  wait_port $BIND 10911 120 && echo "rocketmq: up on $BIND:9876 / $BIND:10911"
}

stop_rmq() {
  [ -f "$DATA/rocketmq/broker.pid" ] && kill "$(cat "$DATA/rocketmq/broker.pid")" 2>/dev/null
  [ -f "$DATA/rocketmq/namesrv.pid" ] && kill "$(cat "$DATA/rocketmq/namesrv.pid")" 2>/dev/null
  rm -f "$DATA/rocketmq"/*.pid
  echo "rocketmq: stopped"
}

# ------------------------------------------------------------- dispatcher ----
free_packaged_ports() {
  systemctl stop etcd 2>/dev/null
  systemctl disable etcd 2>/dev/null
  systemctl stop nats-server 2>/dev/null
  systemctl disable nats-server 2>/dev/null
  systemctl stop redis-server 2>/dev/null
  systemctl disable redis-server 2>/dev/null
}

status() {
  printf '%-8s ' etcd; curl -s -m 2 "http://$BIND:2379/health" || echo down; echo
  printf '%-8s ' nats; curl -s -m 2 "http://$BIND:8222/varz" | head -c 80 || echo down; echo
  printf '%-8s ' kafka; "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BIND:19092" --list 2>/dev/null | head -5 || echo down
  printf '%-8s ' redis; redis-cli -h "$BIND" -p 6379 ping 2>/dev/null || echo down
  printf '%-8s ' amqp; (exec 3<>/dev/tcp/$BIND/5672) 2>/dev/null && { echo up; exec 3<&- 3>&-; } || echo down
  printf '%-8s ' mqtt; (exec 3<>/dev/tcp/$BIND/1883) 2>/dev/null && { echo up; exec 3<&- 3>&-; } || echo down
  printf '%-8s ' rocketmq; (exec 3<>/dev/tcp/$BIND/9876) 2>/dev/null && { echo up; exec 3<&- 3>&-; } || echo down
}

act=${1:-status}
sel=${2:-all}
case "$act" in
  start)
    free_packaged_ports
    [ "$sel" = all ] || [ "$sel" = etcd ] && start_etcd
    [ "$sel" = all ] || [ "$sel" = nats ] && start_nats
    [ "$sel" = all ] || [ "$sel" = kafka ] && start_kafka
    [ "$sel" = all ] || [ "$sel" = redis ] && start_redis
    [ "$sel" = all ] || [ "$sel" = amqp ] && start_amqp
    [ "$sel" = all ] || [ "$sel" = mqtt ] && start_mqtt
    [ "$sel" = all ] || [ "$sel" = rocketmq ] && start_rmq
    ;;
  stop)
    [ "$sel" = all ] || [ "$sel" = etcd ] && stop_etcd
    [ "$sel" = all ] || [ "$sel" = nats ] && stop_nats
    [ "$sel" = all ] || [ "$sel" = kafka ] && stop_kafka
    [ "$sel" = all ] || [ "$sel" = redis ] && stop_redis
    [ "$sel" = all ] || [ "$sel" = amqp ] && stop_amqp
    [ "$sel" = all ] || [ "$sel" = mqtt ] && stop_mqtt
    [ "$sel" = all ] || [ "$sel" = rocketmq ] && stop_rmq
    ;;
  status) status ;;
  *) echo "usage: $0 {start|stop|status} [etcd|nats|kafka|redis|all]"; exit 2 ;;
esac
