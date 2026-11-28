#!/bin/sh
# Runs chunkoverlap over every pair in pairs.txt and writes one JSON line per
# pair to results/<group>.jsonl. Logs go to results/log.txt.
set -u
pairs=${1:-pairs.txt}
out=${2:-results}
mkdir -p "$out"
grep -v '^#' "$pairs" | while IFS="$(printf '\t')" read -r group a b; do
  [ -z "$group" ] && continue
  echo "== $group $a -> $b" >>"$out/log.txt"
  if chunkoverlap -a "$a" -b "$b" >>"$out/$group.jsonl" 2>>"$out/log.txt"; then :; else
    echo "FAILED $a -> $b" >>"$out/log.txt"
  fi
done
