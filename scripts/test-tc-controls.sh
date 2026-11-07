#!/usr/bin/env bash
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

cat > "$tmp/tc" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$TC_RECORD"
EOF
chmod +x "$tmp/tc"
export PATH="$tmp:$PATH"
export TC_RECORD="$tmp/calls"

if "$root/scripts/tc-add.sh" >/dev/null 2>&1; then
  echo "tc-add accepted a missing interface" >&2
  exit 1
fi
if "$root/scripts/tc-del.sh" >/dev/null 2>&1; then
  echo "tc-del accepted a missing interface" >&2
  exit 1
fi

"$root/scripts/tc-add.sh" eth0
"$root/scripts/tc-del.sh" eth0
expected=$(printf '%s\n' \
  'qdisc add dev eth0 root netem delay 100ms 50ms reorder 8% corrupt 5% duplicate 2% 5% loss 5%' \
  'qdisc del dev eth0 root')
actual=$(cat "$TC_RECORD")
if [ "$actual" != "$expected" ]; then
  printf 'unexpected tc calls:\n%s\n' "$actual" >&2
  exit 1
fi
