"""Exercise the original and isolated ETF accounting implementations with fixed input books."""
import argparse
from contextlib import closing
from copy import deepcopy
from decimal import Decimal, ROUND_HALF_UP
from hashlib import file_digest
import importlib.util
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parent.parent.relative_to(PROJECT)
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
CONTROL = LANES.parent / "V1.2中控联调"
ENTRY = NATIVE / "historical_portfolio.py"
REPORT = CONTROL / "historical_03_to_04.py"
MODEL = PROJECT / LANES / "assets/wave2/moderator_canonical_dividend"
ARCHIVED_STOCK = ("historical_portal_run_001", "asset_growth_portal_run_001")
SPX_BOOKS = (
    (PROJECT / LANES / "execution/wave17/moderator_canonical/spx.sqlite3", "spx-20230915-call", 793200),
    (PROJECT / LANES / "assets/wave8/moderator_canonical_series/oct_canonical.sqlite3", "spx-20231020-put", 3004000),
)


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def sha(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def implementations(root):
    sys.path[:0] = [str(root / NATIVE), str(PROJECT / NATIVE),
                    str(PROJECT / LANES / "portal"), str(PROJECT / LANES / "selection")]
    import historical_portfolio as engine

    spec = importlib.util.spec_from_file_location("wave11_native_04", root / REPORT)
    adapter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(adapter)
    return engine, adapter


def packet_for():
    return read(MODEL / "sell_on_ex.json")


def probe(root, database):
    engine, adapter = implementations(root)
    packet = packet_for()
    packet["config"]["fee_bps"] = 25
    book = engine.persist(database, packet)
    result = {"03_fees": book["events"][-1]["fees_to_date"],
              "04_label": adapter.report_inputs(book, "2026-12-07T17:42:25.629008Z")["cost_policy"]}
    try:
        adapter.verify(book)
    except ValueError as error:
        result["04_error"] = str(error)
    packet["config"]["etf_model_terms"] = {"share_unit": "one_fund_share", "share_increment": "1"}
    book = engine.persist(database, packet)
    result["declared_whole_share_fill"] = next(fill["quantity"] for event in book["events"]
                                              for fill in event.get("fills", []))
    print(json.dumps(result))


def verify(root, out):
    engine, adapter = implementations(root)
    original = read(MODEL / "sell_on_ex_book.json")
    old04 = read(MODEL / "canonical_04/report.json")
    clock = old04["first_input_complete_at"]
    db = out / "accounting.sqlite3"
    assert not db.exists() and not db.is_symlink()
    legacy = engine.persist(db, packet_for())
    assert legacy == original and adapter.verify(legacy) == 2
    assert adapter.build_report(adapter.report_inputs(legacy, clock)) == old04

    stock_checks = {}
    for directory in ARCHIVED_STOCK:
        previous = read(PROJECT / CONTROL / directory / "portal_receipt.json")["history"]
        ledger = previous["normalized_ledger"]
        original_ledger = previous["original_ledger"]
        assert adapter.verify(original_ledger) > 0
        assert adapter.report_inputs(original_ledger, ledger["valuations"][0]["available_at"]) == ledger
        assert adapter.build_report(ledger, previous["benchmark_inputs"]) == previous["performance"]
        stock_checks[directory] = previous["performance"]["report_id"]

    cases = {}
    for fee_bps, increment in ((0, "1"), (25, "1"), (25, "0.05")):
        packet = packet_for()
        packet["config"].update(fee_bps=fee_bps, etf_model_terms={"share_unit": "one_fund_share",
                                                                  "share_increment": increment})
        book = engine.persist(db, packet)
        assert engine.persist(db, packet) == engine.load_book(db, book["run_id"]) == book
        assert adapter.verify(book) == 2
        ledger = adapter.report_inputs(book, clock)
        report = adapter.build_report(ledger)
        assert report["cost_policy"] == f"{fee_bps}_bps_one_way_rounded_per_fill_in_USD"
        assert ledger["execution_assumptions"]["etf_model_terms"] == packet["config"]["etf_model_terms"]
        assert not ledger["execution_assumptions"]["actual_broker_orders"]
        fills = [fill for event in book["events"] for fill in event.get("fills", ())]
        assert len(fills) == 2 and [fill["side"] for fill in fills] == ["buy", "sell"]
        assert all(Decimal(fill["quantity"]) % Decimal(increment) == 0 for fill in fills)
        expected_fee = sum((Decimal(fill["notional"]) * fee_bps / 10000)
                           .quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) for fill in fills)
        postings = [row for event in book["events"] for row in event.get("dividend_postings", ())]
        assert [row["stage"] for row in postings] == ["accrue", "pay"]
        assert Decimal(postings[0]["cash_credit"]) == 0
        due = Decimal(fills[0]["quantity"]) * Decimal("1.375875")
        assert Decimal(postings[0]["receivable_change"]) == due
        credit = due.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        assert Decimal(postings[1]["cash_credit"]) == credit
        net = Decimal("100000.00") - Decimal(fills[0]["notional"]) + Decimal(fills[1]["notional"]) + credit - expected_fee
        assert Decimal(report["fees"]) == expected_fee and Decimal(report["closing_nav"]) == net
        case = f"fee{fee_bps}_step{increment}"
        write(out / (case + "_04.json"), report)
        cases[case] = {"run_id": book["run_id"], "report_id": report["report_id"],
                       "trade_quantity": fills[0]["quantity"], "fee_usd": str(expected_fee),
                       "paid_usd": str(credit), "nav_usd": str(net)}

    def rejected(operation, reason):
        try:
            operation()
        except ValueError as error:
            assert str(error) == reason, error
            return
        raise AssertionError("Expected rejection: " + reason)

    variants = {
        "fraction_of_supported_precision": ({"share_unit": "one_fund_share", "share_increment": "0.0000001"}, "ETF_MODEL_SHARE_INCREMENT_INVALID"),
        "zero_step": ({"share_unit": "one_fund_share", "share_increment": "0"}, "ETF_MODEL_SHARE_INCREMENT_INVALID"),
        "option_unit": ({"share_unit": "option_contract", "share_increment": "1"}, "ETF_MODEL_TERMS_INVALID"),
        "attacker_mislabeled_execution": ({"share_unit": "one_fund_share", "share_increment": "1", "executable": True}, "ETF_MODEL_TERMS_INVALID"),
    }
    for terms, reason in variants.values():
        packet = packet_for()
        packet["config"]["etf_model_terms"] = terms
        rejected(lambda: engine.persist(db, packet), reason)
    one = engine.load_book(db, cases["fee25_step1"]["run_id"])
    wrong_fee = deepcopy(one)
    wrong_fee["config"]["fee_bps"] = 10
    rejected(lambda: adapter.verify(wrong_fee), "FILL_CASH_OR_FEE_WRONG")
    wrong_unit = deepcopy(one)
    wrong_unit["config"]["etf_model_terms"]["share_increment"] = "100"
    rejected(lambda: adapter.verify(wrong_unit), "FILL_CASH_OR_FEE_WRONG")
    misclassed = deepcopy(one)
    del misclassed["config"]["asset_class"]
    rejected(lambda: adapter.report_inputs(misclassed, clock), "ETF_MODEL_TERMS_INVALID")

    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        assert conn.execute("SELECT count(*) FROM portfolio_runs").fetchone() == (4,)
        assert conn.execute("SELECT count(*) FROM portfolio_events").fetchone() == (40,)
        assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    print(json.dumps({"cases": cases, "stock_reports_identical": stock_checks,
                      "legacy_etf_report_identical": old04["report_id"], "negative": {
                        **{name: reason for name, (_, reason) in variants.items()},
                        "wrong_fee": "FILL_CASH_OR_FEE_WRONG", "wrong_unit": "FILL_CASH_OR_FEE_WRONG",
                        "terms_on_stock": "ETF_MODEL_TERMS_INVALID"}}, indent=2))



def run(out):
    out.mkdir()
    mirror = out / "mirror"
    originals = {}
    for rel in (ENTRY, REPORT):
        native = PROJECT / rel
        base = HERE / "base" / rel
        final = HERE / "candidate" / rel
        originals[native] = sha(native)
        assert originals[native] in {sha(base), sha(final)}, rel
        dest = mirror / rel
        dest.parent.mkdir(parents=True)
        shutil.copyfile(base, dest)
    patch = HERE / "etf-accounting.patch"
    subprocess.run(["git", "apply", "--check", str(patch)], cwd=mirror, check=True)
    subprocess.run(["git", "apply", str(patch)], cwd=mirror, check=True)
    for rel in (ENTRY, REPORT):
        assert sha(mirror / rel) == sha(HERE / "candidate" / rel)

    def invoke(args, code=0):
        job = subprocess.run([sys.executable, "-B", *map(str, args)], text=True, capture_output=True, timeout=45)
        assert job.returncode == code, (job.args, job.returncode, job.stdout, job.stderr)
        return {"argv": job.args, "exit_code": job.returncode, "reply": json.loads(job.stdout)}

    red = invoke([__file__, "probe", out / "original_probe.sqlite3", "--implementation", HERE / "base"])
    assert red["reply"] == {"03_fees": "489.45", "04_label": "10_bps_one_way_rounded_per_fill_in_USD",
                             "04_error": "FILL_CASH_OR_FEE_WRONG", "declared_whole_share_fill": "233.415407"}
    green = invoke([__file__, "verify", out, "--implementation", mirror])

    portal = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
    policy_path = PROJECT / CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2/state/policies.sqlite3"
    originals[policy_path] = sha(policy_path)
    policies = out / "policies.sqlite3"
    shutil.copyfile(policy_path, policies)
    before = sha(policies)
    rejected_packet = out / "mechanical_fixture_only_model_packet.json"
    packet = packet_for()
    packet["config"].update(fee_bps=25, etf_model_terms={"share_unit": "one_fund_share", "share_increment": "1"})
    write(rejected_packet, packet)
    quotes = HERE / "spy_timed_record.json"
    formal = {}
    for category, submitted in (("accounting_fixture", rejected_packet), ("original_market_message_extraction", quotes)):
        args = [sys.executable, "-B", "-m", "domains.user_config.replay", "--policy-db", str(policies),
                "start", "--policy-scope", "value", "--packet", str(submitted), "--packet-sha256", sha(submitted)]
        rejected = subprocess.run(args, cwd=portal, text=True, capture_output=True, timeout=45)
        reason = json.loads(rejected.stdout)["reason"]
        assert rejected.returncode == 2 and reason == "HISTORICAL_PACKET_NOT_APPROVED" and sha(policies) == before
        formal[category] = {"argv": args, "exit_code": rejected.returncode, "reason": reason}
    spx = {}
    for path, series, nav in SPX_BOOKS:
        originals[path] = sha(path)
        reply = invoke([PROJECT / NATIVE / "historical_spx_research.py", "--db", path, "--series", series, "read"])
        result = reply["reply"]
        assert result["events"][-1]["nav_cents"] == nav and result["formal_admission"] is False
        spx[series] = {"argv": reply["argv"], "closing_nav_usd": str(Decimal(nav).scaleb(-2))}
    assert all(sha(path) == digest for path, digest in originals.items())
    write(out / "verification.json", {
        "status": "PASS_ISOLATED_MODEL_ACCOUNTING_ONLY",
        "native_red": red, "candidate_green": green, "unchanged_spx_research": spx,
        "native_formal_03": formal,
        "formal_admissions_added": 0, "original_sha_before_after": {str(p): digest for p,digest in originals.items()},
    })
    print("PASS original 03/04 red, candidate positive and negative, formal intake refusal, and two SPX controls.")

def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("probe", "verify", "run"))
    cli.add_argument("out", type=Path)
    cli.add_argument("--implementation", type=Path, default=PROJECT)
    args = cli.parse_args()
    out = args.out.resolve()
    assert out.parent == HERE or (args.mode == "probe" and out.parent.parent == HERE), "Use wave11."
    if args.mode == "probe":
        assert not out.exists()
        probe(args.implementation, out)
    elif args.mode == "verify":
        verify(args.implementation, out)
    else:
        run(out)


if __name__ == "__main__":
    main()
