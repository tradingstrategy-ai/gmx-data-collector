#!/usr/bin/env bash
# Refresh funding (all markets, with payer direction) and publish the mark and
# `-8h-funding_rate` companions of every non-BTC/ETH market under /srv/gmx/futures.
# BTC/ETH keep their own jobs. Exits non-zero when any live market stays stale.
set -Eeuo pipefail
umask 007

ROOT=/srv/gmx
REPO="$ROOT/repo"
LOG="$ROOT/logs/market-companions-refresh.log"
mkdir -p "$ROOT/logs" "$ROOT/funding"
exec >>"$LOG" 2>&1
stamp() { date -u +%Y-%m-%dT%H:%M:%SZ; }
trap 'rc=$?; (( rc == 0 )) || printf "[%s] market companions refresh FAILED (exit %s)\n" "$(stamp)" "$rc"' EXIT

# Lock order is always btc-refresh.lock, then market-companions.lock (gmx-btc-funding-refresh takes them in the
# same order). Both jobs write raw/funding/BTC/* and rates/BTC/1h.parquet, so they must never overlap. The BTC job
# normally runs at 03:00 and is done long before 03:30; wait for it rather than skip a whole 12h window.
exec 8>"$ROOT/funding/btc-refresh.lock"
flock -w 1500 8 || { echo "[$(stamp)] the BTC funding refresh still holds btc-refresh.lock"; exit 75; }
exec 9>"$ROOT/funding/market-companions.lock"
flock -n 9 || { echo "[$(stamp)] another market companions refresh owns the lock"; exit 75; }
set -a
# shellcheck disable=SC1091
source "$ROOT/collector.env"
set +a
cd "$REPO"
export PYTHONPATH="$REPO:$REPO/src${PYTHONPATH:+:$PYTHONPATH}"

# Refuse to resume the all-market run from a global cursor that a pre-fix BTC-only run advanced (markets_seen 1):
# it would skip every other market's events. Fix: deploy/server/README.md, "Reset runbook".
if ! "$ROOT/venv/bin/python" scripts/reset_funding_checkpoint.py \
    --checkpoint-dir "$ROOT/funding/arbitrum/checkpoints" --check; then
  echo "[$(stamp)] global funding cursor is flagged polluted; run the reset runbook first"
  exit 78
fi

printf '[%s] extracting funding for all markets (resume, with direction)\n' "$(stamp)"
# No --market: an all-market run reads and writes the global checkpoint. Market-filtered runs (the BTC
# job) use their own scoped checkpoint, so they cannot move this cursor past events they did not collect.
# A bounded run that does not finish still publishes what it did reach and fails on any stale market.
extract_rc=0
"$ROOT/venv/bin/python" scripts/extract_unified_funding.py \
  --resume --tail-window-days 45 --tail-max-minutes 30 \
  --output-dir "$ROOT/funding" --output parquet || extract_rc=$?
printf '[%s] funding extraction exit %s\n' "$(stamp)" "$extract_rc"

printf '[%s] publishing mark and funding companions\n' "$(stamp)"
publish_rc=0
# Serialise the publish with candle collection, which rewrites the same futures directory.
flock -w 1800 "$ROOT/collection.lock" \
  "$ROOT/venv/bin/python" scripts/refresh_native_companions.py --gmx-root "$ROOT" --apply || publish_rc=$?
printf '[%s] publish exit %s\n' "$(stamp)" "$publish_rc"
exit $(( publish_rc != 0 ? publish_rc : extract_rc ))
