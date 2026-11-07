#!/usr/bin/env bash
set -eu

if [ "$#" -ne 1 ] || [ -z "$1" ]; then
  echo "Usage: $0 <interface>" >&2
  exit 2
fi
command -v tc >/dev/null 2>&1 || { echo "tc is required (install iproute2)" >&2; exit 127; }

tc qdisc del dev "$1" root
