#!/bin/sh
# One node of the Redis Cluster: node.sh PORT IP "ALL ADDRESSES"
# The node that is given the list of addresses builds the cluster, once.
port=$1 ip=$2 all=${3:-}
mkdir -p "/data/$port" && cd "/data/$port" || exit 1

if [ -n "$all" ] && [ ! -f built ]; then
  (
    for a in $all; do until redis-cli -h "${a%:*}" -p "${a#*:}" ping >/dev/null 2>&1; do sleep 0.2; done; done
    redis-cli --cluster create $all --cluster-replicas 1 --cluster-yes && touch built
  ) &
fi

# appendfsync always: a 202 is a promise, so the write must be on disk before we answer.
# noeviction: a full buffer must refuse new work, not forget old work.
# cluster-node-timeout: a node that is silent for 2 s is replaced by its copy.
# cluster-require-full-coverage: while one third is down, the other two go on.
exec redis-server --port "$port" --protected-mode no --save "" \
  --appendonly yes --appendfsync always --maxmemory "${MAXMEMORY:-200mb}" --maxmemory-policy noeviction \
  --cluster-enabled yes --cluster-announce-ip "$ip" \
  --cluster-node-timeout 2000 --cluster-require-full-coverage no --repl-diskless-sync-delay 0 \
  --enable-debug-command "${DEBUG_COMMAND:-no}"
