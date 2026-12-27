#!/bin/sh
# Six nodes in one container, for the tests. They crash nodes on purpose; a
# crashed one comes back after 8 seconds, as if someone had replaced the machine.
ip=${IP:-$(hostname -i)}
all=$(for p in 7001 7002 7003 7004 7005 7006; do printf '%s:%s ' "$ip" "$p"; done)
export DEBUG_COMMAND=yes MAXMEMORY=0
for p in 7002 7003 7004 7005 7006; do (while :; do sh /ops/node.sh $p "$ip"; sleep 8; done) & done
while :; do sh /ops/node.sh 7001 "$ip" "$all"; sleep 8; done
