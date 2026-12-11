#!/usr/bin/env bash
# The README's screenshots, taken by the app itself on the real window.
#
#   desktop/scripts/visual.sh              # the whole set
#   desktop/scripts/visual.sh jobs         # one flow (a file name in test/.visual)
#
# Each flow opens the app on the Windows window with
# `nsh test test/.visual/<flow>.test.tsx --target windows`, so the flow picks its
# own appearance and no state carries from one picture to the next. Every picture
# is the full window at 1440 x 900 points: 2880 x 1800 pixels at this machine's
# 2x scale, the size of the README's hand shots. The data is the app's synthetic
# demo and in-test fixtures; no export, runner or network is needed.
#
# A failed flow puts the previous pictures back, so docs/screenshots never holds
# half a set.
set -euo pipefail
cd "$(dirname "$0")/.."

FLOWS=(nodes-light nodes-dark jobs routing schedules)
if [ $# -gt 0 ]; then FLOWS=("$@"); fi

OUT=../docs/screenshots
TEMP_ROOT="${TEMP:-/tmp}/coconutclaw-visual"

# The flow's file, as the README names it.
picture() {
  case "$1" in
    nodes-light) echo apple-light ;;
    nodes-dark) echo apple-dark ;;
    *) echo "$1" ;;
  esac
}

rm -rf "$TEMP_ROOT"
mkdir -p "$TEMP_ROOT/backup"

restore() {
  for file in "$TEMP_ROOT/backup"/*.png; do
    [ -e "$file" ] || continue
    cp "$file" "$OUT/"
  done
}

trap restore EXIT

for flow in "${FLOWS[@]}"; do
  name=$(picture "$flow")
  if [ -f "$OUT/$name.png" ]; then cp "$OUT/$name.png" "$TEMP_ROOT/backup/"; fi
  # Removed, so a flow that passes without writing a picture is caught below.
  rm -f "$OUT/$name.png"
done

START=$(date +%s)
for flow in "${FLOWS[@]}"; do
  name=$(picture "$flow")
  echo "[visual] $flow → $OUT/$name.png"
  if ! nsh test "test/.visual/$flow.test.tsx" --target windows; then
    restore
    echo "[visual] $flow failed; the previous pictures are back in $OUT" >&2
    exit 1
  fi
  if [ ! -f "$OUT/$name.png" ]; then
    restore
    echo "[visual] $flow wrote no picture; the previous pictures are back in $OUT" >&2
    exit 1
  fi
done

trap - EXIT
echo "[visual] $(( $(date +%s) - START )) s for ${#FLOWS[@]} flows, in $OUT"
