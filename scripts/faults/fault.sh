#!/bin/bash
# Inject one fault on the host of the systems under test, hold it, revert it.
# Prints INJ when the fault is in place and REV when it has been reverted.
#
#   fault.sh crash  redis|mqtt|nats1|kafka<N>  <hold_s>
#   fault.sh delay  <ms>                       <hold_s>
#   fault.sh part   <port>[,<port>...]         <hold_s>
#   fault.sh clean
#
# Needs root (tc, iptables, kill).  The defaults describe the testbed of the
# published records; override them through the environment elsewhere.
set -u
PROBE=${SVPROBE_PROBE_IP:-172.17.19.236}   # host the probe runs on
BIND=${SVPROBE_SUT_IP:-172.17.19.239}      # address the systems listen on
DEV=${SVPROBE_DEV:-ens18}                  # interface towards the probe
S=${SVPROBE_SUT_DIR:-/opt/suts}            # layout of scripts/suts/install.sh

clean() {
  tc qdisc del dev $DEV root 2>/dev/null
  while iptables -D INPUT -s $PROBE -j SVFAULT 2>/dev/null; do :; done
  while iptables -D OUTPUT -d $PROBE -j SVFAULT 2>/dev/null; do :; done
  iptables -F SVFAULT 2>/dev/null; iptables -X SVFAULT 2>/dev/null
  true
}

# The pid files of sutctl.sh can name a process that has since exited, so the
# live server is found by its command line and the pid file is rewritten.
live_pid() { # target
  case "$1" in
    redis) pgrep -f "^/usr/bin/redis-server $BIND" | head -1 ;;
    mqtt)  pgrep -f "^/usr/sbin/mosquitto -c $S/conf" | head -1 ;;
    nats1) pgrep -f "nats-server -js -sd $S/data/nats/n1 " | head -1 ;;
    kafka*) pgrep -f "kafka.Kafka $S/conf/kafka/k${1#kafka}.properties" | head -1 ;;
  esac
}

pid_file() {
  case "$1" in
    redis) echo $S/data/redis/redis.pid ;;
    mqtt)  echo $S/data/mqtt.pid ;;
    nats1) echo $S/data/nats/n1.pid ;;
    kafka*) echo $S/data/kafka/k${1#kafka}.pid ;;
  esac
}

start_nats1() {
  nohup nats-server -js -sd $S/data/nats/n1 -p 4222 -m 8222 --server_name n1 --cluster_name svprobe \
    --cluster nats://$BIND:6222 --routes nats://$BIND:6222,nats://$BIND:6223,nats://$BIND:6224 \
    > $S/log/nats-n1.log 2>&1 &
}

start_kafka() { # n
  KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" nohup $S/kafka/bin/kafka-server-start.sh $S/conf/kafka/k$1.properties \
    > $S/log/kafka-k$1.log 2>&1 &
}

wait_port() { # port seconds
  local end=$((SECONDS + $2))
  while [ $SECONDS -lt $end ]; do
    (exec 3<>/dev/tcp/$BIND/$1) 2>/dev/null && { exec 3<&- 3>&-; return 0; }
    sleep 0.1
  done
  return 1
}

kind=$1
case "$kind" in
  clean) clean; echo CLEAN; exit 0 ;;
  crash)
    t=$2; hold=$3
    pid=$(live_pid "$t")
    [ -n "$pid" ] || { echo "NOPID $t"; exit 3; }
    kill -9 "$pid"
    for i in $(seq 1 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.05; done
    echo INJ; sleep "$hold"
    case "$t" in
      redis) bash $S/sutctl.sh start redis > /dev/null 2>&1 ;;
      mqtt)  bash $S/sutctl.sh start mqtt > /dev/null 2>&1 ;;
      nats1) start_nats1; wait_port 4222 20 ;;
      kafka*) start_kafka "${t#kafka}"; wait_port $((19091 + ${t#kafka})) 90 ;;
    esac
    live_pid "$t" > "$(pid_file "$t")"
    echo REV ;;
  delay)
    ms=$2; hold=$3
    clean
    tc qdisc add dev $DEV root handle 1: prio
    tc qdisc add dev $DEV parent 1:3 handle 30: netem delay ${ms}ms
    tc filter add dev $DEV protocol ip parent 1:0 prio 3 u32 match ip dst $PROBE/32 flowid 1:3
    echo INJ; sleep "$hold"
    clean; echo REV ;;
  part)
    ports=$2; hold=$3
    clean
    iptables -N SVFAULT
    for port in ${ports//,/ }; do
      iptables -A SVFAULT -p tcp --dport "$port" -j DROP
      iptables -A SVFAULT -p tcp --sport "$port" -j DROP
    done
    iptables -I INPUT -s $PROBE -j SVFAULT
    iptables -I OUTPUT -d $PROBE -j SVFAULT
    echo INJ; sleep "$hold"
    clean; echo REV ;;
  *) echo "usage: fault.sh crash|delay|part|clean ..."; exit 2 ;;
esac
