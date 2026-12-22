"""Run the public-data handoff across separate 05, 01 and 02 CLI processes."""
import argparse
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import shlex
import subprocess
import sys

from real_handoff import HERE, P1, PROJECT, digest, p1

BUILD = HERE / "real_handoff.py"
INTAKE = HERE / "receive_research_annotation.py"
NATIVE_02 = PROJECT / "02_因子研究与量化选股/V1.2选股制作/build_p1_target.py"
ANNUAL = "FY2023_BASELINE"
QUARTER = "Q3_2024_DISCLOSURE"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--captured-at", required=True)
    parser.add_argument("--run-name", default="run")
    args = parser.parse_args()
    if Path(args.run_name).name != args.run_name or args.run_name in {"", ".", ".."}:
        parser.error("run name must be a new directory below this workspace")
    out = HERE / args.run_name
    out.mkdir()
    commands = []
    checks = {}

    def check(name, condition):
        if not condition:
            raise AssertionError(name)
        checks[name] = "PASS"

    def record(name, *parts, code=0, error=None):
        parts = [str(part.relative_to(PROJECT)) if isinstance(part, Path) else str(part)
                 for part in parts]
        argv = [str(Path(sys.executable).relative_to(PROJECT)), "-B", *parts]
        process = subprocess.run(argv, cwd=PROJECT, capture_output=True, text=True)
        commands.append({"command": shlex.join(argv), "exit_code": process.returncode,
                         "expected_exit_code": code, "artifact": f"{name}.json" if code == 0 else
                         f"{name}.txt"})
        if code != 0:
            (out / f"{name}.txt").write_text(process.stdout + process.stderr)
        if process.returncode != code:
            raise RuntimeError(f"{name}: {process.stdout}{process.stderr}")
        if error:
            check(name, error in process.stdout + process.stderr)
        if code == 0:
            data = json.loads(process.stdout)
            (out / f"{name}.json").write_text(process.stdout)
            return data

    packet = record("input", BUILD, "build-input", "--captured-at", args.captured_at)
    input_path = out / "input.json"
    captured = packet["input_sha256"]
    meetings = {
        "initial": ("2024-11-22T21:30:00Z", "historical_research"),
        "before_initial_price": ("2024-11-22T21:29:59Z", "historical_research"),
        "before_preliminary": ("2024-11-25T11:55:59Z", "historical_research"),
        "preliminary": ("2024-11-25T11:56:00Z", "historical_research"),
        "before_final": ("2024-12-11T11:55:59Z", "historical_research"),
        "final": ("2024-12-11T11:56:00Z", "historical_research"),
        "before_number_revision": ("2024-12-13T04:59:59Z", "historical_research"),
        "number_revision": ("2024-12-13T05:00:00Z", "historical_research"),
        "real_system_replay": ("2024-11-25T11:56:00Z", "replay"),
        "minute_only": ("2024-12-11T11:56:00Z", "verified_public_minute"),
    }
    snapshots = {}
    for name, (when, usage) in meetings.items():
        snapshots[name] = record("05_" + name, BUILD, "publish", input_path,
                                 "--expected-sha256", captured, "--as-of", when, "--usage", usage)

    def card(name, meeting, path, previous=None):
        args = ["--previous", out / f"01_{previous}.json", "--previous-id",
                cards[previous]["card"]["card_id"]] if previous else []
        return record("01_" + name, BUILD, "judge", out / f"05_{meeting}.json",
                      "--expected-sha256", snapshots[meeting]["snapshot_sha256"],
                      "--path", path, *args)

    cards = {}
    cards["value_initial"] = card("value_initial", "initial", "value")
    cards["value_withdraw"] = card("value_withdraw", "preliminary", "value", "value_initial")
    cards["value_revised"] = card("value_revised", "number_revision", "value", "value_withdraw")
    cards["short_preliminary"] = card("short_preliminary", "preliminary", "short_term")
    cards["short_final"] = card("short_final", "final", "short_term", "short_preliminary")

    initial = cards["value_initial"]["card"]
    withdrawal = cards["value_withdraw"]["change"]
    theoretical_cents = 120 * Fraction(4_137_000_000, 274_227_000)
    independent_cap = f"{int(theoretical_cents) // 100}.{int(theoretical_cents) % 100:02d}"
    check("independent_decimal_price_cap", initial["case_buy_price_cap"] == independent_cap)
    check("initial_value_candidate", initial["decision"] == "candidate"
          and initial["reported_close"]["close_usd"] == "16.30")
    check("close_has_availability_delay", "REGULAR_CLOSE" not in snapshots["before_initial_price"]["evidence"])
    check("preliminary_not_available_one_second_earlier", QUARTER not in
          snapshots["before_preliminary"]["evidence"])
    check("withdraws_before_next_open", withdrawal["action"] == "withdraw"
          and withdrawal["supersedes"] == initial["card_id"]
          and withdrawal["effective_at"] < initial["case_next_session_open"] < initial["valid_until"])
    check("revised_value_is_watch", cards["value_revised"]["card"]["decision"] == "watch")
    check("next_quote_pending_without_corroborated_prices",
          cards["value_revised"]["card"]["reported_close"]["session_date"] == "2024-12-06"
          and cards["value_revised"]["card"]["case_buy_price_cap"] is None)

    prior, final = (snapshots[name]["evidence"][QUARTER]["data"] for name in ("before_final", "final"))
    check("final_revision_one_second_boundary", prior["revision"] == 1 and final["revision"] == 2)
    check("revised_short_term_facts",
          prior["payload"]["expense_estimate_usd_range"] == [132_000_000, 154_000_000]
          and final["payload"]["cumulative_expense_correction_usd"] == 151_000_000
          and final["payload"]["adjusted_diluted_eps_usd"] == "0.04")
    check("short_term_has_no_order_even_with_final_eps",
          cards["short_preliminary"]["card"]["decision"] == "insufficient_evidence"
          and "NO_FINAL_EPS" in cards["short_preliminary"]["card"]["reason_codes"]
          and cards["short_final"]["card"]["decision"] == "insufficient_evidence"
          and "NO_FINAL_EPS" not in cards["short_final"]["card"]["reason_codes"]
          and cards["short_final"]["card"]["case_buy_price_cap"] is None)

    original, corrected = (snapshots[name]["evidence"][ANNUAL]["data"]
                           for name in ("before_number_revision", "number_revision"))
    difference = {key: corrected["payload"][key] - original["payload"][key]
                  for key in ("equity_usd", "net_income_usd")}
    check("annual_number_revision_no_lookahead",
          original["revision"] == 1 and corrected["revision"] == 2
          and difference == {"equity_usd": -102_000_000, "net_income_usd": -60_000_000})
    check("historical_replay_does_not_backdate_ingest", snapshots["real_system_replay"]["evidence"] == {})
    check("strict_clock_excludes_coarse_rows", set(snapshots["minute_only"]["evidence"]) == {QUARTER})
    check("eligibility_dated_and_identity_consistent", initial["eligible_case"]
          and initial["symbol"] == "M" and initial["exchange_mic"] == "XNYS"
          and initial["instrument_id"] == "SEC-CIK:0000794367:COMMON")
    sessions = {s["date"]: s for s in packet["sessions"]}
    check("thanksgiving_holiday_and_early_close", "2024-11-28" not in sessions
          and sessions["2024-11-29"]["close_at"] == "2024-11-29T18:00:00Z")
    check("all_cards_preserve_execution_boundary", all(
        card["card"]["execution_eligible"] is False and card["card"]["buy_price_cap"] is None
        for card in cards.values()))

    for name, meeting, previous in (("value_initial", "initial", None),
                                    ("value_withdraw", "preliminary", "value_initial"),
                                    ("short_final", "final", "short_preliminary")):
        previous_args = (["--previous", out / f"01_{previous}.json", "--previous-id",
                          cards[previous]["card"]["card_id"]] if previous else [])
        received = record("02_" + name, INTAKE, out / f"01_{name}.json", out / f"05_{meeting}.json",
                          "--expected-card-id", cards[name]["card"]["card_id"],
                          "--as-of", meetings[meeting][0], *previous_args)
        check(f"02_{name}_annotation_has_no_target",
              received["status"] == "ANNOTATION_ACCEPTED" and received["target_status"] == "NO_TARGET"
              and received["research_change"] == cards[name]["change"] and received["score_rows"] == [])

    record("02_future_card_rejected", INTAKE, out / "01_value_initial.json", out / "05_initial.json",
           "--expected-card-id", initial["card_id"], "--as-of", "2024-11-22T21:29:59Z",
           code=2, error="JUDGMENT_NOT_AVAILABLE")
    snapshot = snapshots["initial"]
    bad = {**snapshot, "as_of": "2024-11-22T21:30:01Z"}
    (out / "modified_snapshot.json").write_text(json.dumps(bad) + "\n")
    record("01_tampered_snapshot_rejected", BUILD, "judge", out / "modified_snapshot.json",
           "--expected-sha256", snapshot["snapshot_sha256"], "--path", "value", code=1,
           error="SNAPSHOT_SHA256_MISMATCH")
    repeated = {**packet, "versions": packet["versions"] + [packet["versions"][0]]}
    del repeated["input_sha256"]
    repeated["input_sha256"] = digest(repeated)
    (out / "duplicate_input.json").write_text(json.dumps(repeated) + "\n")
    record("05_duplicate_version_rejected", BUILD, "publish", out / "duplicate_input.json",
           "--expected-sha256", repeated["input_sha256"], "--as-of", meetings["initial"][0],
           code=1, error="DUPLICATE_EVIDENCE_VERSION")
    record("05_outside_calendar_rejected", BUILD, "publish", input_path,
           "--expected-sha256", captured, "--as-of", "2024-11-21T21:30:00Z",
           code=1, error="CALENDAR_SCOPE_UNKNOWN")
    record("02_existing_target_rejects_real_card", NATIVE_02, "--card", out / "01_value_initial.json",
           "--manifest-sha256", p1.file_checksum(P1 / "manifest.json"), code=1,
           error="UNSUPPORTED_CARD_SCOPE")
    p1_receipt = record("p1_reference_receipt", P1 / "verify.py")
    check("p1_reference_preserves_ingest_boundary", bool(p1_receipt["evidence_versions"]))

    report = {"checks": checks, "check_count": len(checks), "commands": commands,
              "annual_changes_usd": difference, "value_cap_usd": independent_cap,
              "quote_backing": "public_regular_close_with_modeled_availability",
              "cards": {name: {"sha256": data["card"]["card_id"], "decision": data["card"]["decision"],
                              "decision_at": data["card"]["decision_at"], "change": data["change"]}
                        for name, data in cards.items()},
              "input_sha256": captured,
              "source_bindings": packet["source_bindings"],
              "artifacts": {f.name: sha256(f.read_bytes()).hexdigest() for f in sorted(out.iterdir())}}
    (out / "verification.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(f"{len(checks)} checks passed, {len(commands)} CLI invocations; {out.relative_to(PROJECT)}")


if __name__ == "__main__":
    main()
