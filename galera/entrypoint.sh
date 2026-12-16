#!/bin/bash
set -euo pipefail

NODE_NAME="${GALERA_NODE_NAME:-db1}"
BOOTSTRAP="${GALERA_BOOTSTRAP:-0}"
PEERS="${GALERA_PEERS:-db1,db2,db3}"
MY_IP="$(getent hosts "$NODE_NAME" | awk '{print $1; exit}')"

mkdir -p /run/mysqld
chown -R mysql:mysql /run/mysqld /var/lib/mysql

# Only bootstrap a brand-new cluster if this is the bootstrap node, it has no existing
# grastate.dat, AND no other peer is already listening on Galera port 4567.
EXTRA_ARGS=()
if [ "$BOOTSTRAP" = "1" ] && [ ! -f /var/lib/mysql/grastate.dat ]; then
  peer_alive=0
  IFS=',' read -ra peer_arr <<< "$PEERS"
  for p in "${peer_arr[@]}"; do
    if [ "$p" = "$NODE_NAME" ]; then
      continue
    fi
    if timeout 0.5 bash -c "exec 3<>/dev/tcp/$p/4567" >/dev/null 2>&1; then
      peer_alive=1
      break
    fi
  done
  if [ "$peer_alive" = "0" ]; then
    if [ ! -d /var/lib/mysql/mysql ]; then
      cp -a /opt/mysql-seed/. /var/lib/mysql/
      chown -R mysql:mysql /var/lib/mysql
    fi
    EXTRA_ARGS+=("--wsrep-new-cluster")
  fi
fi

# Wait briefly for bootstrap peer on initial join when not bootstrapping
if [ "${#EXTRA_ARGS[@]}" -eq 0 ] && [ ! -f /var/lib/mysql/grastate.dat ]; then
  for _ in $(seq 1 40); do
    if timeout 0.3 bash -c "exec 3<>/dev/tcp/db1/4567" >/dev/null 2>&1 || \
       timeout 0.3 bash -c "exec 3<>/dev/tcp/db2/4567" >/dev/null 2>&1 || \
       timeout 0.3 bash -c "exec 3<>/dev/tcp/db3/4567" >/dev/null 2>&1; then
      break
    fi
    sleep 0.2
  done
fi

exec mariadbd \
  --user=mysql \
  --datadir=/var/lib/mysql \
  --bind-address=0.0.0.0 \
  --port=3306 \
  --skip-name-resolve \
  --performance-schema=OFF \
  --innodb-buffer-pool-size=48M \
  --innodb-log-file-size=16M \
  --innodb-flush-log-at-trx-commit=1 \
  --innodb-autoinc-lock-mode=2 \
  --binlog-format=ROW \
  --max-connections=64 \
  --wsrep-on=ON \
  --wsrep-provider=/usr/lib/galera/libgalera_smm.so \
  --wsrep-cluster-name=galera_eval \
  --wsrep-cluster-address="gcomm://${PEERS}" \
  --wsrep-node-name="$NODE_NAME" \
  --wsrep-node-address="$MY_IP" \
  --wsrep-sst-method=rsync \
  --wsrep-provider-options="gcache.size=16M;gmcast.listen_addr=tcp://0.0.0.0:4567;evs.keepalive_period=PT0.5S;evs.causal_keepalive_period=PT0.5S;evs.inactive_check_period=PT0.5S;evs.suspect_timeout=PT2S;evs.inactive_timeout=PT4S;evs.install_timeout=PT3S" \
  "${EXTRA_ARGS[@]}"
