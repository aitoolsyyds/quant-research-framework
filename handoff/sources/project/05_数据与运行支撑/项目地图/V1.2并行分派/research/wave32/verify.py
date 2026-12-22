"""Exercise the original 05→01 path and verify old historical CLI outputs."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys


HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
PROJECT = HERE.parents[4]
SOURCE = RESEARCH.parent/"selection/wave26"
PORTAL = PROJECT/"05_数据与运行支撑/Investment_OS_2.0"
RUNNER = HERE/"run_candidate.py"
NATIVE = RESEARCH/"real_handoff.py"
POLICY = "US_XNAS_COMMON_REVIEW_V1"
BATCH = "sharadar-20261208-052350-original"


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def step_before(value):
    return (datetime.fromisoformat(value)-timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2)+"\n")
    return path


def reseal(snapshot):
    snapshot.pop("snapshot_sha256")
    snapshot["snapshot_sha256"] = digest(snapshot)
    return snapshot


def legacy_commands():
    old_run = RESEARCH/"run"
    reference = read(old_run/"verification.json")
    immutable_inputs = {f:sha(old_run/f) for f in reference["artifacts"]}

    def rerun(spec):
        argv = shlex.split(spec["command"])
        patched = (PROJECT/argv[2]).resolve() == NATIVE
        if patched:
            argv[2] = str(RUNNER)
        attempt = subprocess.run(argv, cwd=PROJECT, capture_output=True, timeout=35)
        assert attempt.returncode == spec["expected_exit_code"], (argv, attempt.stderr[-1000:])
        artifact = spec["artifact"]
        original = (old_run/artifact).read_bytes()
        if attempt.returncode == 0:
            expected = original
            assert attempt.stdout == expected, artifact
        else:
            reason = original.decode().strip().splitlines()[-1].split(": ")[-1]
            assert reason.encode() in attempt.stdout+attempt.stderr, (reason, attempt.stderr[-1000:])
        return {"command":shlex.join(argv), "exit_code":attempt.returncode, "artifact":artifact,
                "comparison":"byte_identical" if attempt.returncode == 0 else "same_rejection",
                "candidate_entry":patched, "reference_sha256":sha256(original).hexdigest()}
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(rerun, reference["commands"]))
    assert all(sha(old_run/f) == before for f,before in immutable_inputs.items())
    return results


def macys_source_supplement():
    root = RESEARCH/"wave21/run_003"
    runs = read(root/"run.json")["commands"]
    results = []
    for run in runs:
        label = run["label"]
        argv = list(run["command"])
        if (PROJECT/argv[2]).resolve() == NATIVE:
            argv[2] = str(RUNNER)
        proc = subprocess.run(argv,cwd=PROJECT,capture_output=True,timeout=35)
        assert proc.returncode == run["exit_code"], (label, proc.stderr[-1200:])
        if proc.returncode == 0:
            assert read(root/f"{label}.json") == json.loads(proc.stdout), label
        else:
            assert proc.stderr.decode().strip().splitlines()[-1:] == run["stderr_last_line"], label
        results.append({"label":label,"command":shlex.join(argv),"exit_code":proc.returncode,
                        "comparison":"same_json" if proc.returncode == 0 else "same_rejection"})
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True)
    name = parser.parse_args().name
    assert re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]+", name)
    out = HERE/name
    out.mkdir(mode=0o700)
    quotes = out/"quote_state"
    quotes.mkdir(mode=0o700)
    sealed = SOURCE/"isolated_quote_state/quote_batches.sqlite3"
    local = quotes/sealed.name
    shutil.copyfile(sealed, local)
    canonical_05 = PORTAL/"local/data_support/quote_batches.sqlite3"
    initial_state = {str(f.relative_to(PROJECT)): sha(f) for f in (
        NATIVE, canonical_05, sealed, SOURCE/"MSFT_evidence_probe.json", SOURCE/"WMT_evidence_probe.json",
        PORTAL/"domains/data_support/close_batches.py", RESEARCH.parent/"selection/selection.py")}
    proof = read(SOURCE/"verification.json")
    clocks = proof["actual_05_local_licensed_quotes"]
    vendor_at = clocks["metadata_first_received_at"]
    registered = clocks["binding_first_registered_at"]
    decision = proof["public_notice_metadata"]["recorded_at"]
    commands = []

    def run(label, argv, *, code=0, reason=None, cwd=PROJECT, saved=False):
        command = [sys.executable, "-B", *map(str, argv)]
        started = datetime.now(timezone.utc)
        proc = subprocess.run(command, cwd=cwd, capture_output=True, timeout=35)
        ended = datetime.now(timezone.utc)
        assert proc.returncode == code, (label, proc.returncode, proc.stderr[-1250:])
        if reason:
            assert reason.encode() in proc.stderr+proc.stdout, (label, reason, proc.stderr[-1250:])
        entry = {"label":label, "cwd":str(cwd), "command":shlex.join(command), "exit_code":code,
                 "read_started_at":started.isoformat(), "read_completed_at":ended.isoformat()}
        if reason:
            entry["observed_reason"] = reason
        commands.append(entry)
        if code:
            return None
        result = json.loads(proc.stdout)
        if saved:
            target = out/f"{label}.json"
            target.write_bytes(proc.stdout)
            entry["artifact"] = target.name
        return result

    def publish(symbol, cutoff, label):
        packet_path = SOURCE/f"{symbol}_evidence_probe.json"
        result = run(label, [RUNNER, "publish", packet_path, "--expected-sha256", read(packet_path)["input_sha256"],
                             "--as-of", cutoff, "--usage", "replay"], saved=True)
        return out/f"{label}.json", result

    def judge(p, path, label, *, policy=POLICY, state=quotes, code=0, reason=None):
        binding = ["--policy-id", policy, "--close-state", state] if policy is not None else []
        return run(label, [RUNNER, "judge", p, "--expected-sha256", read(p)["snapshot_sha256"], "--path", path,
                           *binding], code=code, reason=reason, saved=code == 0)

    close_command = ["-m", "domains.data_support.close_batches"]
    run("05_one_microsecond_before_vendor_response",
        [*close_command,"inspect","--batch-id",BATCH,"--as-of",step_before(vendor_at)],
        cwd=PORTAL,code=2,reason="CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED")
    run("05_at_vendor_response", [*close_command,"inspect","--batch-id",BATCH,"--as-of",vendor_at], cwd=PORTAL)
    run("05_one_microsecond_before_registration", [*close_command,"read-session","--state",quotes,
        "--session","2026-12-07","--as-of",step_before(registered)],cwd=PORTAL,code=2,reason="CLOSE_BATCH_NOT_VISIBLE")
    native_mark_ids = run("05_at_registration", [*close_command,"read-session","--state",quotes,
        "--session","2026-12-07","--as-of",registered],cwd=PORTAL)
    assert native_mark_ids["marks_only"] and {
        row["security_id"] for row in native_mark_ids["revisions"]} == {"SHARADAR:198508","SHARADAR:199233"}

    snapshots = {}
    before_and_after = {}
    for ticker in ("WMT","MSFT"):
        expected = read(SOURCE/f"{ticker}_native_05_snapshot.json")
        for family, entry in expected["evidence"].items():
            first = entry["data"]["ingested_at"]
            for suffix,cutoff,seen in (("before",step_before(first),False),("at",first,True)):
                tag = f"{ticker}_{family}_{suffix}"
                snap_path, snap = publish(ticker,cutoff,f"05_{tag}")
                assert (family in snap["evidence"]) == seen
                judged = judge(snap_path,"short_term",f"01_{tag}")["card"]
                if family == "LISTING":
                    assert judged["eligible_case"] == seen
                    assert (judged["exchange_mic"], judged["cusip"], judged["listing_evidence_revision"]) == (
                        ("XNAS", proof["public_notice_metadata"][ticker]["cusip"], 1)
                        if seen else (None,None,None)
                    )
                else:
                    assert bool(judged["issuer_observation"]) == seen
                assert judged["execution_eligible"] is False
                before_and_after[tag] = {"cutoff":cutoff, "visible":seen, "card_id":judged["card_id"]}
        snapshots[ticker], actual = publish(ticker, decision, f"05_{ticker}_wave26_replay")
        assert actual == expected

    for suffix,cutoff,seen in (("before",step_before(registered),False),("at",registered,True)):
        snap_path, _ = publish("MSFT",cutoff,f"05_for_01_close_{suffix}_registered")
        c = judge(snap_path,"value",f"01_close_{suffix}_registered")["card"]
        assert bool(c["close_reference"]) == seen and c["firm_ask"] is None

    receipts = {}
    for ticker in ("WMT","MSFT"):
        receipts[ticker] = {}
        for path in ("value","short_term"):
            old = judge(snapshots[ticker],path,f"{ticker}_{path}_old_default",policy=None)
            assert old == read(SOURCE/f"{ticker}_{path}_native_01_card.json")
            label = f"{ticker}_{path}_current"
            card = judge(snapshots[ticker],path,label)["card"]
            assert card["permanent_security_id"] == proof["public_notice_metadata"][ticker]["security_id"]
            assert card["exchange_mic"] == "XNAS" and card["eligible_case"] and card["listing_evidence_revision"] == 1
            assert card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False
            assert "HISTORICAL_LISTING_NOT_ESTABLISHED" not in card["reason_codes"]
            assert {"NO_POINT_IN_TIME_EXECUTABLE_QUOTE","EXECUTABLE_QUOTE_PROJECT_INTAKE_NOT_ESTABLISHED",
                    "ACCOUNT_STRATEGY_ANALYSIS_AUTHORIZATION_NOT_ESTABLISHED","STRATEGY_BUY_LIMIT_NOT_ESTABLISHED",
                    "CURRENT_BUSINESS_POLICY_APPROVAL_NOT_ESTABLISHED","FORMAL_01_DECISION_RECEIPT_NOT_ESTABLISHED"
                   } <= set(card["reason_codes"])
            assert card["close_reference"]["use"] == "valuation_reference_only"
            assert card["close_reference"]["project_05_registered_at"] == registered
            assert card["close_reference"]["actual_source_received_at"] == vendor_at
            assert all(card[k] is None for k in ("buy_price_cap","reported_close","firm_ask","ask_size_shares",
                "account_strategy_authorization","formal_decision_received_at","policy_approval","analysis_target",
                "order","valid_until","quote_project_received_at"))
            # No permission or comparison quote was promoted from the case receipt.
            run(f"02_{ticker}_{path}_reject",
                [RESEARCH.parent/"selection/selection.py","--judgment-card",out/f"{label}.json",
                 "--admission-id","wave32-read-only-policy-review"],code=2,reason="ANNOTATION_OR_UNQUALIFIED_CARD")
            receipts[ticker][path] = card

    actual = judge(snapshots["WMT"],"value","canonical_05_readonly_reference",
                   state=canonical_05.parent)["card"]
    assert actual == receipts["WMT"]["value"]

    judge(snapshots["MSFT"],"value","unknown_policy_version",policy="US_XNAS_COMMON_REVIEW_V2",
          code=1,reason="CURRENT_01_POLICY_VERSION_UNSUPPORTED")
    judge(RESEARCH/"run/05_real_system_replay.json","value","macys_not_rebadged",
          code=1,reason="CURRENT_01_POLICY_SECURITY_NOT_BOUND")

    wrong = read(snapshots["MSFT"])
    wrong["evidence"]["LISTING"] = read(snapshots["WMT"])["evidence"]["LISTING"]
    p = write(out/"cross_security.json",reseal(wrong))
    judge(p,"short_term","cross_security_resealed_rejected",code=1,reason="EVIDENCE_ID_CONFLICT")

    forged = read(snapshots["WMT"])
    forged["business_policy_approval"] = True
    forged["evidence"]["EXECUTABLE_ASK"] = {
        **forged["evidence"]["LISTING"], "id":"UNVERIFIED_ASK",
        "data":{**forged["evidence"]["LISTING"]["data"], "document_id":"EXECUTABLE_ASK",
                "payload":{"price": "1", "quantity": 100, "permission": True}},
    }
    p = write(out/"synthetic_injected_ask.json",reseal(forged))
    judge(p,"value","injected_ask_and_approval_resealed_rejected",code=1,reason="CURRENT_01_05_REPLAY_BINDING_MISMATCH")

    fake_state = out/"changed_quote_copy"
    fake_state.mkdir(mode=0o700)
    altered = fake_state/sealed.name
    shutil.copyfile(sealed,altered)
    with sqlite3.connect(altered) as db:
        # A legitimately packaged SQLite DB with a different file fingerprint must not become a trusted copy.
        db.execute("PRAGMA user_version = 42")
    judge(snapshots["WMT"],"value","changed_05_copy_rejected",state=fake_state,
          code=1,reason="CURRENT_01_EVIDENCE_HASH_MISMATCH")

    old_runs = legacy_commands()
    assert len(old_runs) == 25
    supplement = macys_source_supplement()
    assert len(supplement) == 18
    assert sha(local) == sha(sealed)
    assert all(sha(PROJECT/f) == before for f,before in initial_state.items()), "protected artifact drift"
    verification = {"status":"PASS", "evidence_cutoff_at":decision,
                    "wave26_clocks":{"vendor_response_at":vendor_at,"05_registered_at":registered},
                    "recorded_first_observation_checks":before_and_after,"new_native_commands":commands,
                    "legacy_macys_runs":old_runs,"legacy_macys_supplement_runs":supplement,"real_cards":receipts,"unchanged_sha256":initial_state,
                    "policy_approval":None,"real_executable_cards":0,"new_02_targets":0,"orders":0}
    write(out/"verification.json",verification)
    print(f"PASS {len(commands)} current/native calls and {len(old_runs)+len(supplement)} original Macy’s/P1 calls. Four 01 research cards, zero executable.")


if __name__ == "__main__":
    main()
