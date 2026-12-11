#!/usr/bin/env bash
# The README's screenshots, taken by the app itself on the real window.
#
#   desktop/scripts/visual.sh              # the whole set, in README order
#   desktop/scripts/visual.sh 03-jobs      # one flow (a file name in test/.visual)
#
# Each flow opens the app on the Windows window with
# `nsh test test/.visual/<flow>.test.tsx --target windows`, so the flow picks its
# own appearance and no state carries from one picture to the next. A flow's file
# name is its picture's name, so the six files read as the README's tour. Every
# picture is the full window at 1440 x 900 points: 2880 x 1800 pixels at this
# machine's 2x scale. The data is the app's synthetic demo; no export, runner or
# network is needed.
#
# A failed flow puts the previous pictures back, so docs/screenshots never holds
# half a set.
set -euo pipefail
cd "$(dirname "$0")/.."

FLOWS=(01-nodes 02-node-detail 03-jobs 04-routing 05-schedules 06-nodes-dark)
if [ $# -gt 0 ]; then FLOWS=("$@"); fi

OUT=../docs/screenshots
TEMP_ROOT="${TEMP:-/tmp}/coconutclaw-visual"

rm -rf "$TEMP_ROOT"
mkdir -p "$TEMP_ROOT/backup"

restore() {
  for file in "$TEMP_ROOT/backup"/*.png; do
    [ -e "$file" ] || continue
    cp "$file" "$OUT/"
  done
}

trap restore EXIT

for name in "${FLOWS[@]}"; do
  if [ -f "$OUT/$name.png" ]; then cp "$OUT/$name.png" "$TEMP_ROOT/backup/"; fi
  # Removed, so a flow that passes without writing a picture is caught below.
  rm -f "$OUT/$name.png"
done

START=$(date +%s)
for name in "${FLOWS[@]}"; do
  echo "[visual] $name → $OUT/$name.png"
  if ! nsh test "test/.visual/$name.test.tsx" --target windows; then
    restore
    echo "[visual] $name failed; the previous pictures are back in $OUT" >&2
    exit 1
  fi
  if [ ! -f "$OUT/$name.png" ]; then
    restore
    echo "[visual] $name wrote no picture; the previous pictures are back in $OUT" >&2
    exit 1
  fi
done

trap - EXIT
echo "[visual] $(( $(date +%s) - START )) s for ${#FLOWS[@]} flows, in $OUT"
