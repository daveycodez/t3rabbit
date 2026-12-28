#!/bin/bash
# Checks the types and runs every test, in parts side by side. Needs a T3 Code checkout with its packages installed.
#   tests/run.sh              all tests
#   tests/run.sh "a new PR"   those with this in their name
# T3CODE is where the checkout is, by default beside this repo. PARTS is how many run at once,
# by default half as many as the computer has cores, and 12 at most. Each keeps about one core busy.
# SHARE=2/5 runs only the second of five shares of the tests, and lists them. GitHub runs each share on its own computer.
cd "$(dirname "$0")" || exit 1
T3CODE=$(cd "${T3CODE:-../../t3code}" 2>/dev/null && pwd) || { echo "No T3 Code checkout there. Set T3CODE to its folder."; exit 1; }
ln -sfn "$T3CODE" .t3code
ln -sfn "$T3CODE/evals/node_modules" node_modules
types=$(mktemp -d) && out=$(mktemp -d) || exit 1
trap 'rm -rf "$types" "$out" fake-*-run ./*-run-changed-* check' EXIT

rm -rf check && mkdir check && cp -R ../t3rabbit.ts ../t3rabbit check
# T3 Code's own files can have type errors under these settings, so only those of the workflow count.
tsc=("$T3CODE"/node_modules/.pnpm/typescript@*/node_modules/typescript/lib/tsc.js)
[ -f "${tsc[0]}" ] || { echo "No TypeScript in that checkout. Install its packages."; exit 1; }
node "${tsc[0]}" -p tsconfig.json > "$types/log" & checking=$!

half=$(($(node -p 'os.availableParallelism()') / 2))
parts=${PARTS:-$((half < 1 ? 1 : half > 12 ? 12 : half))}
[ -n "$1" ] && parts=1
for i in $(seq 0 $((parts - 1))); do
  ONLY="$1" CLAIMS=$([ -z "$1" ] && echo "$out") node test.ts "$i/run" > "$out/log-$i" 2>&1 & running[i]=$!
done
for part in "${running[@]}"; do wait "$part" || failed=1; done
wait "$checking"
if grep '^check' "$types/log"; then failed=1; else echo "types: ok"; fi
# A part that ended early has not said how many passed, so what it did say is shown.
for log in "$out"/log-*; do grep -q ' passed; ' "$log" || { failed=1; cat "$log"; }; done
[ -n "$SHARE" ] && cat "$out"/log-* | grep '^ok '
# All that is wrong with each, which can be several lines.
cat "$out"/log-* | awk '/^FAIL/ { more = 1; print; next } more && /^      / { print; next } { more = 0 }'
cat "$out"/log-* | awk '/ passed; / { passed += $1; ran += $3; all = $5 } END { print passed " of " ran " passed, of " all " in " (share ? "share " share : "all"); exit !(ran > 0 && passed == ran && (only || ran == all)) }' only=$([ -n "$1" ] && echo 1) share="$SHARE" || failed=1
exit ${failed:-0}
