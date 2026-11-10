#!/usr/bin/env bash
set -eu

if [ "$#" -ne 1 ] || [ -z "$1" ]; then
  echo "Usage: $0 <interface>" >&2
  exit 2
fi
command -v tc >/dev/null 2>&1 || { echo "tc is required (install iproute2)" >&2; exit 127; }

tc qdisc add dev "$1" root netem delay 100ms 50ms reorder 8% corrupt 5% duplicate 2% 5% loss 5%
