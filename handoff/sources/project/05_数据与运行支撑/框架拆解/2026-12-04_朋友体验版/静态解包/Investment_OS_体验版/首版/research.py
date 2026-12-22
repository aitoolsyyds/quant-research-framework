"""Immutable disclosure snapshots and deterministic accounting checks."""
import re
import urllib.request
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from bs4 import BeautifulSoup

from common import canonical, digest, instant, now, read, save, save_bytes
from quant import HORIZON, BENCHMARK, sessions, xcals

SEC_FEED = "https://data.sec.gov/submissions/CIK0001652044.json"
ACCESSION = "0001652044-25-000087"
SEC_EXHIBIT = "https://www.sec.gov/Archives/edgar/data/1652044/000165204425000087/googexhibit991q32025.htm"
PROMPT_VERSION = "earnings-margin-2025-v1"


def snapshot(dest, meta, raw):
    if not raw or len(raw) > 4_000_000:
        raise ValueError("invalid disclosure document size")
    required = ("event_key", "version", "symbol", "source", "published_at", "available_at", "kind", "data_class")
    if any(not meta.get(key) for key in required):
        raise ValueError("incomplete disclosure metadata")
    if instant(meta["published_at"]) > instant(meta["available_at"]):
        raise ValueError("availability precedes disclosure")
    identity = {key: meta.get(key) for key in (*required, "previous_snapshot_id", "provenance")}
    sha = digest(raw)
    snap_id = digest(canonical([identity, sha]).encode())[:24]
    path = dest / snap_id
    path.mkdir(parents=True, exist_ok=True)
    document = path / "original.html"
    if not document.exists():
        save_bytes(document, raw)
    if digest(document.read_bytes()) != sha:
        raise ValueError("frozen source changed")
    meta_path = path / "snapshot.json"
    if not meta_path.exists():
        save(meta_path, {**identity, "id": snap_id, "sha256": sha, "retrieved_at": now().isoformat(),
                         "document": "original.html"})
    return read(meta_path)


def alphabet(dest, source=None, submissions=None):
    def retrieve(url):
        req = urllib.request.Request(url, headers={"User-Agent": "Personal Investment OS evidence review"})
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.read(4_000_001)
    import json

    filing = json.loads(Path(submissions).read_bytes() if submissions else retrieve(SEC_FEED))["filings"]["recent"]
    offset = filing["accessionNumber"].index(ACCESSION)
    accepted = filing["acceptanceDateTime"][offset]
    return snapshot(dest, {
        "event_key": "GOOGL:2025Q3:8-K-2.02", "version": ACCESSION,
        "published_at": accepted, "available_at": accepted, "symbol": "GOOGL",
        "source": SEC_EXHIBIT, "kind": "earnings_release", "data_class": "public_filing",
        "provenance": {"acceptance_source": SEC_FEED, "timestamp_basis": "SEC filing acceptance",
                       "scope": "public EDGAR exhibit for personal research"},
    }, Path(source).read_bytes() if source else retrieve(SEC_EXHIBIT))


def demo_packet(dest, *, revision=False, previous=None):
    current = 310 if revision else 280
    adjustment = 0 if revision else 40
    raw = f"""<!doctype html><html lang="en"><title>Synthetic earnings fixture</title>
<table><tr><td>Revenues</td><td>1,000</td><td>1,000</td></tr>
<tr><td>Operating income (GAAP)</td><td>300</td><td>{current}</td></tr>
<tr><td>add: EC fine</td><td>0</td><td>{adjustment}</td></tr>
<tr><td>Operating income, excluding the EC fine (Non-GAAP)</td><td>300</td><td>{current+adjustment}</td></tr>
</table></html>"""
    stamp = "2025-11-10T21:08:00+00:00" if revision else "2025-10-29T20:01:48+00:00"
    return snapshot(dest, {
        "event_key": "SYNTHETIC:GOOGL:2025Q3", "version": "r2" if revision else "r1",
        "previous_snapshot_id": previous,
        "published_at": stamp, "available_at": stamp, "symbol": "GOOGL",
        "source": "fixture:synthetic-earnings", "kind": "earnings_release", "data_class": "fixture",
    }, raw.encode())


def verified_facts(root, meta):
    raw = (root / meta["id"] / meta["document"]).read_bytes()
    if digest(raw) != meta["sha256"]:
        raise ValueError("disclosure SHA-256 mismatch")
    html = BeautifulSoup(raw, "html.parser")
    table = next((table for table in html.find_all("table")
                 if "Operating income, excluding the EC fine (Non-GAAP)" in table.get_text(" ", strip=True)
                 and "add: EC fine" in table.get_text(" ", strip=True)), None)
    if table is None:
        raise ValueError("证据不足：公告缺少经验证的 EC 罚款调节表")
    facts = {}
    labels = {
        "Revenues": "revenue", "Operating income (GAAP)": "operating_income",
        "add: EC fine": "ec_fine",
        "Operating income, excluding the EC fine (Non-GAAP)": "adjusted_income",
    }
    for row in table.find_all("tr"):
        cells = [" ".join(cell.stripped_strings) for cell in row.find_all("td", recursive=False)]
        if not cells:
            continue
        label = re.sub(r"\s+", " ", cells[0]).strip()
        if label not in labels:
            continue
        nums = [int(cell.replace(",", "")) for cell in cells[1:] if re.fullmatch(r"\d[\d,]*", cell)]
        if len(nums) == 3 and cells[-1] == "%":
            nums.pop()
        if len(nums) != 2:
            raise ValueError(f"ambiguous column values for {label}")
        facts[labels[label]] = {"prior": nums[0], "current": nums[1], "row": label,
                               "cells": cells, "snapshot_id": meta["id"]}
    if set(facts) != set(labels.values()):
        raise ValueError(f"incomplete reconciliation rows: {sorted(facts)}")
    result = {}
    for period in ("prior", "current"):
        r, p, a, total = (facts[key][period] for key in ("revenue", "operating_income", "ec_fine", "adjusted_income"))
        if r <= 0 or a < 0 or p + a != total:
            raise ValueError("disclosure reconciliation does not balance")
        result[period] = {"gaap_pct": round(Decimal(p) / r * 100, 6),
                          "adjusted_pct": round(Decimal(total) / r * 100, 6)}
    facts["recomputed"] = result
    return facts


def accounting_review(facts):
    """Report the filed reconciliation using fixed rules and the extracted source cells."""
    prior, current = (facts["recomputed"][period] for period in ("prior", "current"))
    return {
        "financial": {"provider": "deterministic_accounting", "source_rows": [facts[key]["row"] for key in
                      ("revenue", "operating_income", "ec_fine", "adjusted_income")],
                      "margins_pct": {"prior": prior, "current": current}},
        "counter": {"provider": "deterministic_accounting", "gaap_change_pp": current["gaap_pct"] - prior["gaap_pct"],
                    "adjusted_change_pp": current["adjusted_pct"] - prior["adjusted_pct"],
                    "adjustment_as_filed": facts["ec_fine"]["current"],
                    "interpretation": "Eligibility depends on the disclosed exclusion; the charge remains part of GAAP."},
        "report": {"provider": "deterministic_accounting", "model": None, "tokens": 0,
                   "rule_version": "ec-fine-reconciliation-v1", "status": "arithmetic_verified"},
    }


def make_card(meta, facts, agent):
    values = facts["recomputed"]
    prior, current = values["prior"], values["current"]
    gaap = Decimal(current["gaap_pct"]) - Decimal(prior["gaap_pct"])
    adjusted = Decimal(current["adjusted_pct"]) - Decimal(prior["adjusted_pct"])
    event_date = instant(meta["available_at"]).date()
    days = sessions(event_date, str(event_date + timedelta(days=90)))
    cal = xcals.get_calendar("XNYS")
    event_time = instant(meta["available_at"])
    first_trade = next(day for day in days if cal.session_open(day) > event_time)
    final_session = days[days.get_loc(first_trade) + HORIZON]
    return {
        "id": "hyp-" + meta["id"], "version": meta["version"], "snapshot": meta, "facts": facts,
        "required_review": True, "benchmark": BENCHMARK, "variable": "change in operating margin excluding disclosed EC fine",
        "status": "needs_review", "forecast_horizon_sessions": HORIZON,
        "eligible_from": cal.session_open(first_trade).isoformat(),
        "valid_until": cal.session_open(final_session).isoformat(),
        "invalid_conditions": ["amended disclosure supersedes source", "reconciliation fails",
                               "either side misses an as-of input", "event window expires"],
        "scope_limit": "A filed EC-fine adjustment is supported. Broader one-off earnings and comparable margins for the full pool are unverified.",
        "gaap_eligible": gaap > 0, "adjusted_eligible": adjusted > 0,
        "disagreement_changes_eligibility": (gaap > 0) != (adjusted > 0),
        "gaap_change_pp": str(gaap), "adjusted_change_pp": str(adjusted),
        "agent": agent,
    }
