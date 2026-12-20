#!/bin/sh
set -eu
id=11111111-2222-4333-8444-555555555555
echo "Publish synthetic order ORD-1042"
ack=$(flux publish orders 123456789 '{"order":"ORD-1042","units":3}' "$id")
echo "$ack"
offset=$(printf '%s' "$ack" | sed -n 's/.*"offset":\([0-9]*\).*/\1/p')
echo "Replay one record from partition 2"
flux replay orders 2 "$offset" 1
echo "Inspect HTTP counters"
flux inspect
