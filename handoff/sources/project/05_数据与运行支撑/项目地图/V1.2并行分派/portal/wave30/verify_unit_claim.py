"""Read the native MCACU source and prove redacted as-of Portal delivery."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile, copytree
import sqlite3
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
AREA = Path("05_数据与运行支撑/Investment_OS_2.0")
V12 = WAVE.parents[1]
SOURCE = V12 / "execution/wave28/accepted"
REVIEW = SOURCE.parent / "moderator_canonical/CANONICAL_READBACK.json"
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
OLD = V12 / "portal/moderator_wave26_merger_extension/state_054200892935/asset_research_preview.sqlite3"
ETF = V12 / "research/wave31/moderator_canonical/state/asset_research_preview.sqlite3"
CONTROL = V12.parent / "V1.2中控联调"
CASE = "unit-claim-mcacu"
UNKNOWN = "unit-claim-amciu"
PAGE = "/apps/web/asset-research-preview"
API = "/api/asset-research-preview"
FORMAL_API = "/api/admitted-research-history"
PREVIEW = "domains.historical_performance.asset_research"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def load(path):
    return json.loads(path.read_bytes())


def older(value):
    return (datetime.fromisoformat(value) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def rows(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        stored = db.execute("SELECT id,body,digest FROM portal_records ORDER BY id").fetchall()
    for _, body, checksum in stored:
        assert sha256(body.encode()).hexdigest() == checksum
    return {key: json.loads(body) for key, body, _ in stored}


def verify(out, *, canonical=False):
    out.mkdir(mode=0o700)
    portal = (PROJECT if canonical else WAVE / "mirror") / AREA
    state = out / "state"
    state.mkdir(mode=0o700)
    db_name = "asset_research_preview.sqlite3"
    preview_db = state / db_name
    copyfile(OLD, preview_db)
    # Preserve the just-merged ETF record as originally registered by its independent lane.
    with closing(sqlite3.connect(ETF.as_uri() + "?mode=ro", uri=True)) as src:
        etf_row = src.execute("SELECT kind,id,owner,body,digest FROM portal_records").fetchall()
    assert len(etf_row) == 1 and etf_row[0][1] == "spy-etf-close-20210730"
    with closing(sqlite3.connect(preview_db)) as db, db:
        db.execute("INSERT INTO portal_records VALUES(?,?,?,?,?)", etf_row[0])
    prior = rows(preview_db)
    assert len(prior) == 20
    assert sum(key.startswith("cash-merger-") for key in prior) == 15
    assert set(prior) - {key for key in prior if key.startswith("cash-merger-")} == {
        "spy-etf", "spx-cash", "spx-20231020-put", "spy-option-same-day", "spy-etf-close-20210730"}
    source_files = [REVIEW, OLD, ETF, NATIVE / "historical_unit_claim.py", NATIVE / "historical_unit_claim_registry.json",
                    NATIVE / "historical_portfolio.py", CONTROL / "historical_03_to_04.py",
                    *(SOURCE / name for name in ("ledger.sqlite3", "run_time.json", "MCACU_03_packet.json",
                                                 "MCACU_03_book.json", "MCACU_04_input.json", "MCACU_04_report.json"))]
    frozen = {path: digest(path) for path in source_files}
    review = load(REVIEW)
    source04 = load(SOURCE / "MCACU_04_report.json")
    commands, requests, services = [], [], []

    def no_quote_body(raw):
        hidden = (b'"price"', b'"price_grid"', b'"marks"', b'"successor_open_usd"', b'"original_quote"',
                  b'"successor_quote"', b'"gross_common_only_mark"', b'"vendor_action_rows"')
        assert all(key not in raw for key in hidden)

    def command(name, *args, status=0, json_response=True, archive=True):
        argv = [sys.executable, "-B", *map(str, args)]
        proc = subprocess.run(argv, cwd=portal, capture_output=True, timeout=30)
        assert proc.returncode == status, (name, proc.stderr.decode())
        commands.append({"name": name, "argv": argv, "cwd": str(portal), "exit": proc.returncode,
                         "stdout_sha256": sha256(proc.stdout).hexdigest(), "raw_stdout_persisted": archive,
                         "stderr": proc.stderr.decode()})
        if archive:
            no_quote_body(proc.stdout)
            (out / (name + ".json")).write_bytes(proc.stdout)
        return json.loads(proc.stdout) if json_response else proc.stderr.decode().strip()

    def run_preview(name, operation, case=CASE, *rest, status=0):
        return command(name, "-m", PREVIEW, "--state-dir", state, operation, "--case", case, *rest, status=status)

    native = command("canonical_03_read", NATIVE / "historical_unit_claim.py", "read", "--packet",
                     SOURCE / "MCACU_03_packet.json", "--db", SOURCE / "ledger.sqlite3", archive=False)
    assert native == load(SOURCE / "MCACU_03_book.json") and native["run_id"] == review["run_id"]
    # Invoke the full 04 adapter independently with the pre-existing research environment.
    cross_check = """
import json,sys
from decimal import localcontext
from pathlib import Path
sys.path.insert(0,sys.argv.pop(1))
import historical_03_to_04 as h
base=Path(sys.argv[1])
def read(name): return json.loads((base/name).read_bytes())
book=read('MCACU_03_book.json')
frozen=read('MCACU_04_input.json')
with localcontext() as ctx:
    ctx.prec=48
    assert h.verify(book)==1
    regenerated=h.report_inputs(book,frozen['valuations'][0]['available_at'])
    assert regenerated==frozen
    rebuilt=h.build_report(regenerated)
assert rebuilt==read('MCACU_04_report.json')
print(json.dumps({'report_id':rebuilt['report_id'],'source_ledger_id':rebuilt['source_ledger_id'],'exact_04_parity':True}))
"""
    assert command("canonical_04_reconcile", "-c", cross_check, CONTROL, SOURCE)["report_id"] == review["report_id"]
    published = run_preview("first_publish", "publish-preview")
    payload = published["data"]
    assert payload["report"] == source04 and payload["evidence"]["source_run_id"] == review["run_id"]
    assert payload["report"]["source_ledger_id"] == native["events"][-1]["ledger_id"]
    rights = payload["unit_claim"]
    assert rights["theoretical_common_shares"] == "0.027364"
    assert rights["theoretical_right_shares"] == "0.0027364"
    assert rights["total_theoretical_units"] == "0.0301004"
    assert rights["formal_pool_admitted"] is False
    for field in ("actual_redemption", "actual_delivered_shares", "actual_fractional_delivery_at", "actual_sellable_shares",
                  "actual_sellable_at", "actual_cash_usd", "actual_cash_at", "historical_project_received_at"):
        assert rights[field] is None
    available = published["available_at"]
    early = older(available)
    assert datetime.fromisoformat(source04["first_input_complete_at"]) <= datetime.fromisoformat(published["registered_at"])
    assert published["availability_clock"] == "wall_clock_utc"
    hidden = {"status": "not_yet_available", "decision_at": early}
    first = {"status": "available", "decision_at": available, **published}
    assert run_preview("earlier_cli", "read", CASE, "--decision-at", early) == hidden
    assert run_preview("first_cli", "read", CASE, "--decision-at", available) == first
    assert run_preview("unregistered_cli", "publish-preview", UNKNOWN, status=2)["reason"] == (
        "ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED")
    assert set(rows(preview_db)) == set(prior) | {CASE}

    # Edit only isolated fixture copies and recompute local JSON fingerprints.
    fixture = out / "altered_source"
    copytree(SOURCE, fixture / "accepted")
    wrong_packet = fixture / "accepted/fabricated_packet.json"
    altered = load(SOURCE / "MCACU_03_packet.json")
    altered["proof"]["rights_allocation_assumption"] = "unconditional_delivered"
    altered["config"]["proof_sha256"] = sha256(canonical_json(altered["proof"]).encode()).hexdigest()
    wrong_packet.write_text(canonical_json(altered))
    assert command("rehashed_unapproved_03_packet", NATIVE / "historical_unit_claim.py", "read", "--packet",
                   wrong_packet, "--db", SOURCE / "ledger.sqlite3", status=2, json_response=False) == (
        "UNIT_CLAIM_PACKET_NOT_REGISTERED")
    fabricated_report = fixture / "accepted/MCACU_04_report.json"
    altered_report = dict(source04)
    altered_report.pop("report_id")
    altered_report["closing_nav"] = "999.00"
    altered_report["report_id"] = sha256(canonical_json(altered_report).encode()).hexdigest()
    fabricated_report.write_text(canonical_json(altered_report))
    displaced = ("import sys; from pathlib import Path; "
                 "from domains.historical_performance import asset_unit_claim as u, asset_research as a; "
                 "u.ROOT = Path(sys.argv.pop(1)); a.main()")
    assert command("rehashed_04_source_report_denied", "-c", displaced, fixture, "--state-dir", state,
                   "publish-preview", "--case", CASE, status=2)["reason"] == "ASSET_RESEARCH_SOURCE_HASH_MISMATCH"
    copyfile(SOURCE / "MCACU_04_report.json", fabricated_report)
    copyfile(wrong_packet, fixture / "accepted/MCACU_03_packet.json")
    assert command("unapproved_native_archive_denied", "-c", displaced, fixture, "--state-dir", state,
                   "publish-preview", "--case", CASE, status=2)["reason"] == "ASSET_RESEARCH_SOURCE_HASH_MISMATCH"

    @contextmanager
    def serve(name, directory):
        argv = [sys.executable, "-B", "serve.py"]
        if not canonical:
            # The mirror symlinks point to the original, read-only ETF inputs.
            mount = ("import sys; from pathlib import Path; import serve; "
                     "from domains.historical_performance import etf_close_preview as etf; "
                     "etf.PROJECT=Path(sys.argv.pop(1)); serve.main()")
            argv = [sys.executable, "-B", "-c", mount, str(PROJECT)]
        argv += ["--port", "0", "--state-dir", str(directory), "--asset-research-preview"]
        logfile = out / (name + ".log")
        with logfile.open("wb") as stream:
            proc = subprocess.Popen(argv, cwd=portal, stdin=subprocess.DEVNULL, stdout=stream, stderr=stream)
            proof = {"name": name, "argv": argv, "pid": proc.pid, "cwd": str(portal)}
            services.append(proof)
            try:
                limit = time.monotonic() + 12
                while time.monotonic() < limit:
                    lines = logfile.read_text().splitlines()
                    banner = next((line for line in lines if line.startswith("Investment OS: http://127.0.0.1:")), None)
                    if banner:
                        proof["url"] = banner.split(" ", 2)[2].removesuffix("/apps/web/")
                        break
                    assert proc.poll() is None, lines
                    time.sleep(.025)
                else:
                    raise RuntimeError("Portal startup did not finish")
                yield proof["url"]
            finally:
                if proc.poll() is None:
                    proc.terminate()
                proof["exit"] = proc.wait(timeout=6)
                proof["log_sha256"] = digest(logfile)

    opener = build_opener(ProxyHandler({}))

    def fetch(name, base, path, *, html=False, status=200, **query):
        url = base + path + ("?" + urlencode(query) if query else "")
        try:
            response = opener.open(url, timeout=10)
        except HTTPError as error:
            response = error
        with response:
            observed, raw, media = response.code, response.read(), response.headers.get_content_type()
        artifact = out / (name + (".html" if html else ".json"))
        artifact.write_bytes(raw)
        requests.append({"name": name, "url": url, "http": observed, "sha256": digest(artifact)})
        assert observed == status and media == ("text/html" if html else "application/json"), (name, observed)
        if name.startswith(("mcacu_", "forged_", "earlier_")):
            no_quote_body(raw)
        return raw.decode() if html else json.loads(raw)

    seal = digest(preview_db)
    for boot in ("first", "reopen1", "reopen2"):
        with serve(boot, state) as base:
            if boot == "first":
                project_page = fetch("normal_history_page", base, "/apps/web/research-history", html=True)
                assert f'href="{PAGE}"' in project_page
                asset_page = fetch("normal_preview_page", base, PAGE, html=True)
                assert f'href="{PAGE}?case={CASE}"' in asset_page
                assert fetch("earlier_http", base, API, case=CASE, decision_at=early) == hidden
                html = fetch("earlier_page", base, PAGE, html=True, case=CASE, decision_at=early)
                assert "该时点尚无可用预览" in html and "0.0301004" not in html
                assert fetch("unknown_unit_http", base, API, status=404, case=UNKNOWN)["error"] == (
                    "ASSET_RESEARCH_PREVIEW_UNKNOWN")
                assert fetch("unknown_inaqu_http", base, API, status=404, case="unit-claim-inaqu")["error"] == (
                    "ASSET_RESEARCH_PREVIEW_UNKNOWN")
                fetch("report_not_formally_admitted", base, FORMAL_API + "/" + review["run_id"], status=404)
            assert fetch("mcacu_" + boot, base, API, case=CASE, decision_at=available) == first
            page = fetch("mcacu_page_" + boot, base, PAGE, html=True, case=CASE, decision_at=available)
            for text in ("普通股未赎回", "实际是否赎回", "0.027364", "0.0027364", "0.0301004", "实际交付股数", "实际可卖股数",
                         "实际现金金额与到账时间", "未知", "未计入，沿用正式口径", review["report_id"], available):
                assert text in page, text
            if boot == "first":
                original_page = page
            else:
                assert page == original_page
            for name, item in prior.items():
                stamp = item["available_at"]
                assert fetch(f"{boot}_{name}", base, API, case=name, decision_at=stamp) == {
                    "status": "available", "decision_at": stamp, **item}
                if name == "spy-etf-close-20210730":
                    etf_page = fetch("etf_close_page_" + boot, base, PAGE, html=True, case=name, decision_at=stamp)
                    assert "沿用账本持仓的前日估值" in etf_page and 'id="asset-unit-claim"' not in etf_page
        assert run_preview("retry_" + boot, "publish-preview") == published
        assert digest(preview_db) == seal

    forged = out / "forged_preview"
    copytree(state, forged)
    changed = load(out / "first_publish.json")
    changed["data"]["unit_claim"].update(actual_sellable_shares="1", actual_cash_usd="100.00", formal_pool_admitted=True)
    fake = canonical_json(changed)
    changed["data"]["case"] = UNKNOWN
    changed["data"]["report"]["scope"] = "isolated_asset_history_acceptance"
    fake_alias = canonical_json(changed)
    with closing(sqlite3.connect(forged / db_name)) as db, db:
        db.execute("UPDATE portal_records SET body=?,digest=? WHERE id=?", (fake, sha256(fake.encode()).hexdigest(), CASE))
        db.execute("INSERT INTO portal_records VALUES(?,?,?,?,?)", ("sealed_asset_research_preview", UNKNOWN,
                   "SHARADAR:633502", fake_alias, sha256(fake_alias.encode()).hexdigest()))
    with serve("rehashed_record_probe", forged) as base:
        assert fetch("forged_record", base, API, case=CASE, status=409)["error"] == (
            "ASSET_RESEARCH_PREVIEW_CONTENT_CONFLICT")
        assert fetch("forged_unregistered_alias", base, API, case=UNKNOWN, status=404)["error"] == (
            "ASSET_RESEARCH_PREVIEW_UNKNOWN")
    assert digest(preview_db) == seal and all(digest(path) == expected for path, expected in frozen.items())
    assert set(rows(preview_db)) == set(prior) | {CASE}
    assert all(item["exit"] == -15 for item in services)
    return {"status": "PASS", "app_root": str(portal), "canonical_app": canonical,
            "first_available_at": available, "before_first_available": early,
            "case": CASE, "rights": rights, "report_id": review["report_id"], "native_03_run_id": review["run_id"],
            "canonical_04_first_input_at": source04["first_input_complete_at"],
            "unchanged_legacy_cases": sorted(prior), "two_identical_http_reopens": True,
            "preview_db_sha256": seal, "native_commands": commands, "http": requests, "services": services,
            "source_sha256_before_after": {str(p): d for p, d in frozen.items()},
            "formal_pool_admitted": False, "licensed_quote_body_in_delivery": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--canonical", action="store_true")
    args = parser.parse_args()
    out = args.out.resolve()
    assert out.is_relative_to(WAVE)
    evidence = verify(out, canonical=args.canonical)
    (out / "verification.json").write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n")
    print(evidence["status"], len(evidence["native_commands"]), len(evidence["http"]),
          len(evidence["unchanged_legacy_cases"]))
