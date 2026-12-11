#!/bin/sh
if [ "$NETEM" = "on" ]; then
    tc qdisc add dev eth0 root netem delay "$NETEM_DELAY" "$NETEM_JITTER" loss "$NETEM_LOSS"
fi
tc qdisc show dev eth0
exec python publishers.py --broker mosquitto "$@"
