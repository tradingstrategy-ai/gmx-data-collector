# GMX server collection on vitalik8

The server deployment writes beneath `/srv/gmx`; the collector's data root is
`/srv/gmx/user_data`, so candles resolve to
`/srv/gmx/user_data/data/gmx/futures`. The daily snapshot and recent-candle job
share `/srv/gmx/collection.lock` and do not restore state from GitHub Releases.

## Install and seed

Use the existing `avik:data` service identity and `/srv/gmx/{repo,venv,user_data,incidents}`.
Install the pinned repository revision at `/srv/gmx/repo` and its locked
runtime at `/srv/gmx/venv`. Run `deploy/server/prepare-gmx-data-root.sh` once
before collection. It creates symlinks from the collector's expected
`/srv/gmx/user_data/data/gmx/{futures,snapshots,tickers,apy,volumes,ticks,tick_volume,checkpoints}`
paths to the existing top-level directories without moving data. Existing
non-empty target directories cause the script to stop. Install the user systemd
units from `deploy/systemd/user/` into `~/.config/systemd/user/`; the `avik`
user manager has lingering enabled so schedules continue without an interactive
login. The optional `/srv/gmx/collector.env` may contain
`ARBITRUM_RPC_URL` and `HYPERSYNC_API_TOKEN`; keep it mode `0600`, owned by
`avik:data`, and never put credentials in unit files or the repository.

Before the first collection, compare file counts and coverage through the
symlinked paths against the existing directories. Inventory existing candle
gaps; repair those still inside the API window and write out-of-window gaps to
`/srv/gmx/incidents`.

Run a bounded manual daily snapshot and OHLCV refresh. Confirm their outputs,
reports, and checkpoints remain beneath `/srv/gmx`. The recent-candle job
runs every 12 hours with a 160-hour continuity audit window, just under the
shortest observed 1-minute API history window. Live probes found at least
6 days 22 hours of 1-minute history (10,000-row endpoint limit), with no 429s.
Three full runs refreshed 515 symbol/timeframe files in 259.3s, 237.4s, and
236.1s, with zero failed pairs and zero recent gaps. A 12-hour interval keeps about 13.8x
margin against the shortest observed history window while requiring only two
refreshes per day. Both runs finished far below half the interval. Recheck
these values if GMX changes endpoint limits or response behavior.

## Timers and logs

Install and review units before enabling:

```sh
install -m 0644 /srv/gmx/repo/deploy/systemd/user/gmx-* "$HOME/.config/systemd/user/"
systemctl --user daemon-reload
systemctl --user start gmx-daily-collection.service
systemctl --user start gmx-ohlcv-collection.service
journalctl --user -u gmx-daily-collection.service -u gmx-ohlcv-collection.service
```

After confirming output/state advancement and a clean recent continuity audit,
enable both schedules:

```sh
systemctl --user enable --now gmx-daily-collection.timer gmx-ohlcv-collection.timer
systemctl --user list-timers 'gmx-*'
```

A nonzero run fails its oneshot unit and is visible in the journal. Unresolved
candle gaps and failed symbol/timeframe fetches also create durable JSON files
in `/srv/gmx/incidents`.

## Stop and rollback

```sh
systemctl --user disable --now gmx-daily-collection.timer gmx-ohlcv-collection.timer
systemctl --user stop gmx-daily-collection.service gmx-ohlcv-collection.service
```

Preserve `/srv/gmx/user_data` and `/srv/gmx/incidents` during rollback. Do not
remove historical GitHub Release assets. Do not disable the old scheduled
collection path until both server jobs have been verified and the seeded state
is confirmed complete.

## Mark and funding companions (all markets except BTC/ETH)

Candle collection does not write the `-1h-mark` or `-8h-funding_rate` feathers
that replays and the data guard read. BTC and ETH have their own jobs
(`gmx-btc-funding-refresh`, `gmx-btc-eth-archive-refresh`); every other market
had no writer after the legacy cron path stopped on 2026-10-24.
`gmx-market-companions-refresh.service` extracts funding for all markets, then
`scripts/refresh_native_companions.py` stages mark (derived from the oracle
candles, volume 0) and funding, grades each market against its own tips and
publishes only markets that pass. A stale market fails the unit.

Market-filtered funding runs keep their own checkpoint
(`*_checkpoint.<SYMBOL>.json`), so the BTC job no longer moves the global
cursor that the all-market run resumes from.

Dry run (writes nothing under `/srv/gmx`):

```sh
/srv/gmx/venv/bin/python /srv/gmx/repo/scripts/refresh_native_companions.py --gmx-root /srv/gmx
```

### BTC job and the companions job share files

Both write `funding/arbitrum/raw/funding/BTC/*` and `rates/BTC/1h.parquet`, so they take the same two
locks in the same order: `funding/btc-refresh.lock`, then `funding/market-companions.lock`. The service is
also `After=gmx-btc-funding-refresh.service` (ordering only; never `Conflicts=`, which would kill a running
BTC job). `gmx-market-companions-refresh.sh` waits up to 25 min for the BTC lock. The BTC script
(`/srv/gmx/repo/deploy/server/gmx-btc-funding-refresh.sh`) is not tracked in this repository; after
`exec 9>"$ROOT/funding/btc-refresh.lock"; flock -n 9 ...` it needs two more lines:

```sh
exec 8>"$ROOT/funding/market-companions.lock"
flock -n 8 || { echo 'market companions refresh owns the lock'; exit 75; }
```

### What a published companion means

* `-1h-mark` is **not** an exchange mark price: it is the oracle candle copied with volume 0
  (`"mark_source": "oracle_candle_proxy"` in `funding/market_companion_refresh.json`, in every grade).
* A symbol is published only when it has no hole in the last 45 days and no already-published row went
  missing; otherwise it is `failed`, nothing of it is replaced and the unit exits 1.
* Replaced files are copied to `research/companion-backups/<UTC stamp>/` first (14 days kept) and published
  files are `0660`, group `data`.
* `dropped_rejected_hours` lists hours the exporter refused (null rate or unknown direction);
  `missing_8h_funding` lists live symbols that have no `-8h-funding_rate` file and cannot get one.

### Reset runbook (first deploy, or after a long outage)

The global `funding_factor_checkpoint.json` was advanced past other markets' events by BTC-only runs
(`markets_seen: 1`). The refresh script refuses to run (exit 78) while it is in that state. Do these in order;
nothing here starts or enables a service by itself:

1. Merge and pull the repo on `/srv/gmx/repo`. The BTC timer keeps running; do **not** enable the companions
   timer yet. Add the two lock lines above to the untracked BTC script.
2. Check: `/srv/gmx/venv/bin/python scripts/reset_funding_checkpoint.py --check` exits 3 (polluted).
3. Dry run: `... scripts/reset_funding_checkpoint.py` prints `from_block` (about 529972506) and `to_block`
   (the fee-per-size cursor, 517764114). Nothing is written.
4. Apply, while neither refresh job is running (it takes both locks and refuses with exit 75 otherwise):
   `... scripts/reset_funding_checkpoint.py --apply`. It first seeds
   `funding_factor_checkpoint.BTC.json` from the old global cursor (so the BTC job does not rescan from
   genesis), then keeps the old file as `.bak-<stamp>`, rewinds the global one and writes
   `funding_factor_reset.json`. `--check` now exits 0.
5. Confirm `checkpoints/funding_factor_checkpoint.BTC.json` exists with `last_block` near the old cursor. If
   the BTC unit ever runs before step 4 it seeds that file itself from the global cursor, which is also correct.
6. Start by hand, repeatedly: `systemctl --user start gmx-market-companions-refresh.service` (each run is
   bounded to 30 min of extraction) until `funding/market_companion_refresh.json` reports `"status": "ok"`.
7. Only then: `systemctl --user enable --now gmx-market-companions-refresh.timer`.
