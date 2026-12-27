#!/bin/sh
# Healthy means: every slot is served, and this node has its copy or its master.
port=${1:-6379}
redis-cli -p "$port" cluster info | grep -q '^cluster_state:ok' || exit 1
redis-cli -p "$port" info replication | tr -d '\r' | grep -qE '^(connected_slaves:1|master_link_status:up)$'
