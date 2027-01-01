#!/bin/sh
# Runs a build and prints the most memory that was in use meanwhile, so that it is seen to grow.
#
#     ./scripts/build-memory.sh blood build arc.main -o target/arc
#
# On a runner of GitHub it adds 24 GB of swap for the build. That is a safety net: at the beginning of 2027 the server took less
# than 10 GB, and a runner has 16. But a build that needs more ends without a word as "The runner has received a shutdown signal",
# and nobody would know why. From 75 % of the memory on there is a warning, while there is still room.
# The swap is off before the tests: some of them use up the memory on purpose.
set -eu
[ -r /proc/meminfo ] || exec "$@"

# In MB, with what is in the swap.
used() { awk '/^MemTotal|^SwapTotal/ { s += $2 } /^MemAvailable|^SwapFree/ { s -= $2 } END { print int(s / 1024) }' /proc/meminfo; }
has=$(awk '/^MemTotal/ { print int($2 / 1024) }' /proc/meminfo)
most=$(mktemp)
swap=""
if [ "${GITHUB_ACTIONS:-}" = true ]; then
  swap=/swap-for-the-build
  sudo fallocate -l 24G "$swap"
  sudo chmod 600 "$swap"
  sudo mkswap "$swap" > /dev/null
  sudo swapon "$swap"
fi
before=$(used)
echo "$before" > "$most"
(
  top=$before
  while sleep 1; do
    now=$(used)
    if [ "$now" -gt "$top" ]; then top=$now; echo "$top" > "$most"; fi
  done
) &
watcher=$!
ended=0
"$@" || ended=$?
kill "$watcher"
if [ -n "$swap" ]; then
  sudo swapoff "$swap"
  sudo rm "$swap"
fi
top=$(cat "$most")
rm "$most"
line="Memory for the build: $((top - before)) MB; with the $before MB from before that is $((100 * top / has)) % of the machine's $has MB"
echo "$line"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then echo "$line" >> "$GITHUB_STEP_SUMMARY"; fi
if [ "${GITHUB_ACTIONS:-}" = true ] && [ "$top" -ge $((has * 3 / 4)) ]; then echo "::warning title=The build needs much memory::$line"; fi
exit "$ended"
