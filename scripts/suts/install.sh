#!/usr/bin/env bash
# Install the systems under test (SUTs) used by the probe campaigns.
#
# Target: Ubuntu 22.04/24.04 x86_64, root, no docker.
# Preference: apt first, because the versions then match what a distribution ships
# and no download step can fail silently.  Only Kafka has no apt package here and is
# installed from the Apache tarball.
#
#   ./install.sh            # install
#   ./install.sh check      # report what is present and where
set -euo pipefail

ROOT=/opt/suts
mkdir -p "$ROOT/dl" "$ROOT/bin" "$ROOT/data" "$ROOT/log" "$ROOT/conf"

have() { command -v "$1" >/dev/null 2>&1; }

link() { # binary -> $ROOT/bin
  local path
  path=$(command -v "$1" || true)
  [ -n "$path" ] && ln -sf "$path" "$ROOT/bin/$1" || true
}

if [ "${1:-install}" = "check" ]; then
  for b in redis-server redis-cli etcd etcdctl nats-server java tar; do
    printf '%-14s %s\n' "$b" "$(command -v "$b" || echo MISSING)"
  done
  printf '%-14s %s\n' kafka "$([ -x "$ROOT/kafka/bin/kafka-server-start.sh" ] && echo "$ROOT/kafka/bin/kafka-server-start.sh" || echo MISSING)"
  exit 0
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update -qq

# --- redis, etcd, nats, java -------------------------------------------------
# noble ships etcd 3.4 and nats-server 2.10 in universe; jammy ships etcd-server too.
apt-get install -y -qq redis-server etcd-server etcd-client openjdk-17-jre-headless \
                       unzip curl ca-certificates >/dev/null
apt-get install -y -qq nats-server >/dev/null 2>&1 || true

# The distribution units are not used: the campaign starts its own instances on its
# own ports from conf/ and data/, and a systemd unit fighting for 2379 would win.
for unit in redis-server etcd nats-server; do
  systemctl stop "$unit" >/dev/null 2>&1 || true
  systemctl disable "$unit" >/dev/null 2>&1 || true
done

link redis-server; link redis-cli; link etcd; link etcdctl; link nats-server

# --- nats fallback ------------------------------------------------------------
if ! have nats-server; then
  if [ ! -x "$ROOT/bin/nats-server" ]; then
    ( cd "$ROOT/dl" && curl -fsSL --retry 3 -o nats.tgz \
        https://github.com/nats-io/nats-server/releases/download/v2.10.22/nats-server-v2.10.22-linux-amd64.tar.gz \
      && tar xzf nats.tgz \
      && cp nats-server-v2.10.22-linux-amd64/nats-server "$ROOT/bin/" )
  fi
fi

# --- kafka (no apt package) ---------------------------------------------------
if [ ! -x "$ROOT/kafka/bin/kafka-server-start.sh" ]; then
  if [ ! -d "$ROOT/dl/kafka_2.13-3.7.1" ]; then
    ( cd "$ROOT/dl" && curl -fsSL --retry 3 -o kafka.tgz \
        https://archive.apache.org/dist/kafka/3.7.1/kafka_2.13-3.7.1.tgz \
      && tar xzf kafka.tgz )
  fi
  ln -sfn "$ROOT/dl/kafka_2.13-3.7.1" "$ROOT/kafka"
fi

echo "--- installed ---"
"$0" check
echo
echo "Start the clusters with scripts/suts/sutctl.sh start all"
echo "Note: consul is deliberately absent -- it would duplicate etcd's story (both are"
echo "Raft key-value stores) and add a fifth column with no new property to measure."
