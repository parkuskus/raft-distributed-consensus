#!/usr/bin/env bash
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

cat > "$tmp/tc" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$TC_RECORD"
exit "${TC_EXIT_CODE:-0}"
EOF
chmod +x "$tmp/tc"
export PATH="$tmp:$PATH"
export TC_RECORD="$tmp/calls"
export TC_EXIT_CODE=0
: > "$TC_RECORD"

expect_status() {
  expected_status=$1
  shift
  actual_status=0
  "$@" >/dev/null 2>&1 || actual_status=$?
  if [ "$actual_status" -ne "$expected_status" ]; then
    echo "Expected exit $expected_status from $*, got $actual_status" >&2
    exit 1
  fi
}

for script in "$root/scripts/tc-add.sh" "$root/scripts/tc-del.sh"; do
  if [ ! -x "$script" ]; then
    echo "$script must be executable" >&2
    exit 1
  fi
  expect_status 2 "$script"
  expect_status 2 "$script" ""
  expect_status 2 "$script" eth0 extra
done
if [ -s "$TC_RECORD" ]; then
  echo "Invalid arguments must not invoke tc" >&2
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

# A rejected qdisc operation (for example an existing root qdisc) must reach the caller.
export TC_EXIT_CODE=17
expect_status 17 "$root/scripts/tc-add.sh" eth0
expect_status 17 "$root/scripts/tc-del.sh" eth0

echo "tc controls: executable scripts, argument validation, netem settings, and error propagation passed"
