from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRESETS = ROOT / "presets"


def _tickers(name: str) -> list[str]:
    payload = json.loads((PRESETS / name).read_text(encoding="utf-8"))
    return [str(symbol) for symbol in payload["tickers"]]


def test_cash_acquired_apge_is_absent_from_every_active_projection() -> None:
    names = (
        "r2k-health-care.json", "r2k-tier-top-500.json", "r2k-tier-mid-500.json",
        "r2k.json", "russell-2000-current.json", "trend-engine-all-equity-universe.json",
    )
    for name in names:
        payload = json.loads((PRESETS / name).read_text(encoding="utf-8"))
        projections = [payload, *payload.get("groups", {}).values()]
        for projection in projections:
            assert "APGE" not in projection["tickers"], name
            assert all("APGE" not in pair for pair in projection.get("pairs", [])), name


def test_current_russell_2000_preset_matches_its_issuer_eligibility_record() -> None:
    # Current IWM holdings are a separate issuer-derived roster, not the
    # historical sector classification or a permanently fixed company count.
    payload = json.loads((PRESETS / "russell-2000-current.json").read_text())
    current = payload["tickers"]
    provenance = payload["provenance"]
    counts = provenance["eligibility_counts"]
    assert current and len(current) == len(set(current)) == counts["eligible_unique_tickers"]
    assert counts["duplicate_canonical_tickers"] == 0
    assert payload["source_holdings_as_of"] == provenance["holdings_as_of"]
    assert provenance["fund_ticker"] == "IWM"
    assert re.fullmatch(r"[0-9a-f]{64}", provenance["raw_content_sha256"])
    assert {"MDV", "BBBY", "TALK", "LEG", "RMAX", "TWO", "CRNX", "HLX"}.isdisjoint(
        current
    )


def test_r2k_aggregate_declares_its_exact_ticker_and_pair_counts() -> None:
    payload = json.loads((PRESETS / "r2k.json").read_text(encoding="utf-8"))
    declared = re.search(
        r"— (\d+) companies, (\d+) sectors, (\d+) pairs$", payload["description"]
    )

    assert declared is not None
    assert tuple(map(int, declared.groups())) == (
        len(payload["tickers"]),
        len(tuple(name for name in payload["groups"] if not name.startswith("tier-"))),
        len(payload["pairs"]),
    )


def test_trend_engine_equity_union_contains_russell_and_other_inputs_once() -> None:
    russell = _tickers("russell-2000-current.json")
    other = _tickers("trend-engine-universe.json")
    combined = _tickers("trend-engine-all-equity-universe.json")

    assert len(combined) == len(set(combined)) == len(set(russell) | set(other))
    assert set(combined) == set(russell) | set(other)
    assert {"MDV", "BBBY", "TALK", "LEG", "RMAX", "TWO", "CRNX", "HLX"}.isdisjoint(
        combined
    )
