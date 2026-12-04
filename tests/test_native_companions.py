"""Native-root refresh of the non-BTC/ETH mark and funding companions."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from gmx_historical_data.funding_state import scoped_checkpoint_path
from gmx_historical_data.native_companions import refresh_native_companions
from tests._funding_release_fixtures import HOUR, hours, write_companion, write_futures

NOW = datetime(2026, 12, 4, 10, 30, tzinfo=UTC)
TIP = datetime(2026, 12, 4, 9, 0, tzinfo=UTC)
START = datetime(2026, 11, 1, tzinfo=UTC)
OLD_TIP = datetime(2026, 11, 26, 3, 0, tzinfo=UTC)


def _rates(root: Path, symbol: str, end: datetime) -> None:
    rates = root / "funding" / "arbitrum" / "rates" / symbol
    rates.mkdir(parents=True, exist_ok=True)
    stamps = hours(START, int((end - START) / HOUR) + 1)
    pl.DataFrame(
        {
            "timestamp": stamps,
            "funding_rate_hourly": [1e-6] * len(stamps),
            "longs_pay_shorts": [True] * len(stamps),
        }
    ).with_columns(pl.col("timestamp").dt.replace_time_zone("UTC")).write_parquet(
        rates / "1h.parquet"
    )


def _root(tmp_path: Path, *, rates_end: datetime = TIP) -> Path:
    root = tmp_path / "gmx"
    futures = root / "futures"
    count = int((TIP - START) / HOUR) + 1
    for symbol in ("AAVE", "BTC"):
        write_futures(futures, symbol, START, count)
        _rates(root, symbol, rates_end)
    # The state found on the host: companions stuck on 2026-11-26, funding under the -8h- name.
    old = hours(START, int((OLD_TIP - START) / HOUR) + 1)
    write_companion(futures, "AAVE", "mark", old)
    write_companion(futures, "AAVE", "funding_rate", old, tf="8h")
    return root


def _tip(path: Path):
    return pl.read_ipc(path, columns=["date"], memory_map=False)["date"].max()


def _digest(root: Path) -> dict[str, str]:
    return {
        str(p): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def test_dry_run_grades_stale_companions_and_writes_nothing(tmp_path: Path) -> None:
    root = _root(tmp_path)
    before = _digest(root)

    report = refresh_native_companions(root, now=NOW)

    assert report["applied"] is False
    assert report["ok"] == ["AAVE"]
    assert report["published"] == {}
    assert _digest(root) == before


def test_apply_extends_mark_and_8h_funding_to_the_source_tip_keeping_history(
    tmp_path: Path,
) -> None:
    root = _root(tmp_path)
    futures = root / "futures"

    report = refresh_native_companions(root, apply=True, now=NOW)

    assert report["status"] == "ok"
    assert _tip(futures / "AAVE_USDC_USDC-1h-mark.feather") == TIP
    funding = futures / "AAVE_USDC_USDC-8h-funding_rate.feather"
    assert _tip(funding) == TIP
    assert pl.read_ipc(funding, memory_map=False)["date"].min() == START
    # Freqtrade would rename (and crash a read-only reporter on) an hourly file: never leave one.
    assert not (futures / "AAVE_USDC_USDC-1h-funding_rate.feather").exists()


def test_btc_and_eth_are_left_to_their_own_publishers(tmp_path: Path) -> None:
    root = _root(tmp_path)
    refresh_native_companions(root, apply=True, now=NOW)
    assert not (root / "futures" / "BTC_USDC_USDC-1h-mark.feather").exists()


def test_stale_funding_source_fails_loudly_and_is_not_published(tmp_path: Path) -> None:
    root = _root(tmp_path, rates_end=OLD_TIP)
    mark_before = _digest(root / "futures")

    report = refresh_native_companions(root, apply=True, now=NOW)

    assert report["status"] == "failed"
    assert report["failed"] == ["AAVE"]
    assert any("funding ends" in p for p in report["grades"]["AAVE"]["problems"])
    assert _digest(root / "futures") == mark_before


def test_delisted_market_is_skipped_not_failed(tmp_path: Path) -> None:
    root = _root(tmp_path)
    write_futures(root / "futures", "DEAD", START, 24)
    _rates(root, "DEAD", START + timedelta(hours=23))

    report = refresh_native_companions(root, now=NOW)

    assert report["skipped"] == ["DEAD"]
    assert report["status"] == "ok"


def test_market_filtered_runs_use_their_own_checkpoint(tmp_path: Path) -> None:
    cp = tmp_path / "checkpoints"
    assert (
        scoped_checkpoint_path(cp, "funding_factor", None) == cp / "funding_factor_checkpoint.json"
    )
    # A BTC-only run must never move the cursor an all-market resume reads.
    assert (
        scoped_checkpoint_path(cp, "funding_factor", "BTC/USD")
        == cp / "funding_factor_checkpoint.BTC.json"
    )
    assert scoped_checkpoint_path(cp, "fee_per_size", "ETH/USD") != scoped_checkpoint_path(
        cp, "fee_per_size", None
    )


@pytest.mark.parametrize("script", ["extract_funding_factor.py", "extract_funding_fee_per_size.py"])
def test_extractors_use_the_scoped_checkpoint(script: str) -> None:
    text = (Path(__file__).parents[1] / "scripts" / script).read_text()
    assert "prepare_scoped_checkpoint(" in text
    assert 'checkpoint_dir / "funding_factor_checkpoint.json"' not in text
    assert 'checkpoint_dir / "fee_per_size_checkpoint.json"' not in text


def test_reset_checkpoint_is_dry_run_by_default_and_rewinds_with_apply(tmp_path: Path) -> None:
    import json
    import sys

    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import reset_funding_checkpoint as reset

    cp = tmp_path / "cp"
    cp.mkdir()
    (cp / "funding_factor_checkpoint.json").write_text(
        json.dumps({"last_block": 900, "metadata": {"markets_seen": 1}})
    )
    (cp / "fee_per_size_checkpoint.json").write_text(json.dumps({"last_block": 500}))

    assert reset.main(["--checkpoint-dir", str(cp)]) == 0
    assert json.loads((cp / "funding_factor_checkpoint.json").read_text())["last_block"] == 900

    assert reset.main(["--checkpoint-dir", str(cp), "--lock-dir", str(tmp_path), "--apply"]) == 0
    assert json.loads((cp / "funding_factor_checkpoint.json").read_text())["last_block"] == 500
    assert list(cp.glob("funding_factor_checkpoint.json.bak-*"))
