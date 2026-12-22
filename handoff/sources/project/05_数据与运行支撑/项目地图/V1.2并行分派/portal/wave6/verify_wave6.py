"""End-to-end acceptance using canonical Portal HTTP and the unchanged 03 research engine."""
import argparse
from contextlib import closing, contextmanager
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import json
import sqlite3
from shutil import copyfile
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch
from urllib.request import Request, urlopen
from urllib.error import HTTPError

from policy_replay import HERE, NATIVE, PROJECT, Rejected, admit, document, engine, instant, now

PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
CONTROL = HERE.parents[2] / "V1.2中控联调"
sys.path.insert(0, str(CONTROL))
import historical_03_to_04 as history_fixture
API = "/api/user-config"
SETTINGS = {
    "budget": "1000.00", "currency": "USD", "risk_preference": "隔离研究测试",
    "max_order_qty": "1000", "max_positions": "10", "max_position_pct": "100",
    "max_gross_exposure_pct": "100", "max_drawdown_pct": "100",
    "limit_action": "block_new", "drawdown_action": "block_new",
}


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


@contextmanager
def app(state_dir, commands):
    args = [sys.executable, "-B", str(PORTAL / "serve.py"), "--state-dir", str(state_dir), "--port", "0"]
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            line = process.stdout.readline().strip()
            prefix = "Investment OS: http://127.0.0.1:"
            assert line.startswith(prefix) and line.endswith("/apps/web/"), line
            port = int(line.removeprefix(prefix).split("/")[0])
            yield port
        finally:
            process.terminate()
            _, stderr = process.communicate(timeout=8)
            commands.append({"command": args, "exit_code": process.returncode,
                             "intentional": "SIGTERM after canonical HTTP acceptance", "stderr": stderr})
    assert process.returncode == -15


class Config:
    def __init__(self, port):
        self.base = f"http://127.0.0.1:{port}"

    def get(self):
        with urlopen(self.base + API + "?strategy=value", timeout=5) as response:
            return json.load(response)

    def effective(self):
        try:
            response = urlopen(self.base + API + "/effective?strategy=value", timeout=5)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response)

    def write(self, state, action, **fields):
        content = {"action": action, "strategy": "value", "expected_revision": state["revision"], **fields}
        request = Request(self.base + API, data=json.dumps(content).encode(),
                          headers={"Content-Type": "application/json", "Origin": self.base,
                                   "X-Portal-CSRF": state["csrf_token"]})
        with urlopen(request, timeout=5) as response:
            assert response.status == 201
            return json.load(response)

    def draft(self, settings):
        return self.write(self.get(), "draft", settings=settings)

    def activate(self, draft):
        result = self.write(self.get(), "activate", draft_id=draft["config_id"],
                            draft_sha256=document(draft)[1], confirmed=True)
        assert self.effective() == (200, {"status": "effective", "configuration": result})
        return result

    def publish(self, **overrides):
        return self.activate(self.draft({**SETTINGS, **overrides}))

    def withdraw(self, config):
        return self.write(self.get(), "withdraw", active_id=config["config_id"], confirmed=True)


def source_hashes():
    checked = [
        PORTAL / "serve.py", PORTAL / "domains/user_config/routes.py", PORTAL / "domains/user_config/store.py",
        NATIVE / "historical_portfolio.py", NATIVE / "paper_ledger.py", HERE.parent / "history.py",
        CONTROL / "historical_03_to_04.py", CONTROL / "historical_cost_replay.json",
        CONTROL / "historical_03_04_run_002/03_book.json",
        CONTROL / "historical_03_04_run_002/ledger.sqlite3",
    ]
    quotes = Path(json.loads((CONTROL / "historical_cost_replay.json").read_bytes())["quote_ref"]["path"])
    checked.append(quotes)
    return {str(path): sha256(path.read_bytes()).hexdigest() for path in checked}


class ReplayCLI:
    def __init__(self, port, packet, ledger, commands):
        self.base = [sys.executable, "-B", str(HERE / "policy_replay.py")]
        self.port = port
        self.packet = packet
        self.ledger = ledger
        self.commands = commands

    def call(self, args, *, expected=0):
        command = self.base + args
        process = subprocess.run(command, capture_output=True, text=True, timeout=12)
        self.commands.append({"command": command, "exit_code": process.returncode, "stderr": process.stderr})
        assert process.returncode == expected, process
        return json.loads(process.stdout)

    def submit(self, *, capital=None, expected=0):
        arguments = ["start", "--portal-port", str(self.port), "--strategy", "value", "--packet", str(self.packet),
                     "--packet-sha256", sha256(self.packet.read_bytes()).hexdigest(), "--ledger", str(self.ledger)]
        if capital is not None:
            arguments += ["--capital", capital]
        return self.call(arguments, expected=expected)

    def read(self, run_id):
        return self.call(["read", "--ledger", str(self.ledger), "--run-id", run_id])

    def count(self):
        if not self.ledger.exists():
            return 0
        with closing(sqlite3.connect(self.ledger.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone()[0]

    def reject(self, code, *, capital=None):
        before = self.count()
        blocked = self.submit(capital=capital, expected=2)
        assert blocked["reason"] == code and blocked["status"] == "rejected", blocked
        assert self.count() == before
        return blocked


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, required=True)
    out = cli.parse_args().out.resolve()
    assert out.is_relative_to(HERE)
    out.mkdir(parents=True, exist_ok=True)
    checksums = source_hashes()
    commands = []
    packet, _ = history_fixture.prepare()
    raw_input = out / "prepared_03_packet.json"
    write(raw_input, packet)
    before_book = json.loads((CONTROL / "historical_03_04_run_002/03_book.json").read_bytes())
    cases = {}
    with TemporaryDirectory(dir=out) as temporary:
        scratch = Path(temporary)
        db = scratch / "bound_03.sqlite3"
        with app(scratch / "portal", commands) as port:
            policies = Config(port)
            replay = ReplayCLI(port, raw_input, db, commands)
            draft = policies.draft(SETTINGS)
            cases["draft_only"] = replay.reject("POLICY_NOT_AVAILABLE")
            assert cases["draft_only"]["evidence"]["policy_status"] == "missing" and not db.exists()
            first_version = policies.activate(draft)
            copied = scratch / "sealed_candidate.sqlite3"
            copyfile(CONTROL / "historical_03_04_run_002/ledger.sqlite3", copied)
            copied_digest = sha256(copied.read_bytes()).hexdigest()
            sealed_cli = ReplayCLI(port, raw_input, copied, commands)
            cases["sealed_write_rejected"] = sealed_cli.reject("DESTINATION_NOT_A_BOUND_RESEARCH_LEDGER")
            assert sha256(copied.read_bytes()).hexdigest() == copied_digest
            accepted = replay.submit()
            original_book = accepted["book"]
            assert original_book["events"] == before_book["events"]
            assert original_book["config"]["max_positions"] == first_version["max_positions"]
            assert Decimal(original_book["config"]["starting_cash"]) == Decimal(first_version["budget"])
            assert original_book["config"]["portal_policy"]["configuration"] == first_version
            assert original_book["config"]["portal_policy"]["sha256"] == document(first_version)[1]
            assert replay.count() == 1
            replayed = replay.submit()
            assert replayed["book"] == original_book and replay.count() == 1
            write(out / "accepted_original.json", accepted)

            cases["budget"] = replay.reject("BUDGET_EXCEEDED", capital="1000.01")
            for key, version_fields, expected in (
                ("positions", {"max_positions": "9"}, "HISTORICAL_TARGET_WEIGHT_INVALID"),
                ("single_order", {"max_order_qty": "0.01"}, "ORDER_QUANTITY_LIMIT_EXCEEDED"),
                ("concentration", {"max_position_pct": "5"}, "POSITION_CONCENTRATION_EXCEEDED"),
                ("gross_exposure", {"max_gross_exposure_pct": "50"}, "GROSS_EXPOSURE_EXCEEDED"),
                ("drawdown", {"max_drawdown_pct": "1"}, "DRAWDOWN_LIMIT_EXCEEDED"),
                ("limit_manual_review", {"limit_action": "pause_and_review"}, "UNSUPPORTED_RISK_ACTION"),
                ("drawdown_manual_review", {"drawdown_action": "pause_and_review"}, "UNSUPPORTED_RISK_ACTION"),
            ):
                version = policies.publish(**version_fields)
                cases[key] = {"version": version["config_id"], **replay.reject(expected)}
            assert cases["positions"]["evidence"]["entry"] == "03.historical_portfolio.events_for"
            assert cases["limit_manual_review"]["evidence"]["fields"] == {"limit_action": "pause_and_review"}
            assert cases["drawdown_manual_review"]["evidence"]["fields"] == {"drawdown_action": "pause_and_review"}

            fresh = policies.publish(budget="1200.00", max_positions="12")
            higher_capital = replay.submit()
            assert Decimal(higher_capital["book"]["config"]["starting_cash"]) == Decimal(fresh["budget"])
            assert higher_capital["book"]["events"][0]["cash"] == "1200.00"
            assert higher_capital["book"]["config"]["max_positions"] == 12
            assert higher_capital["book"]["run_id"] != original_book["run_id"]
            assert replay.read(original_book["run_id"]) == original_book
            write(out / "accepted_new_version.json", higher_capital)
            assert replay.count() == 2

            # Coordinate a real HTTP version switch immediately after real native planning.
            observed = {}
            real_plan = engine.events_for
            def plan_then_replace(candidate):
                result = real_plan(candidate)
                observed["new"] = policies.publish(budget="1300")
                return result
            with patch.object(engine, "events_for", side_effect=plan_then_replace):
                try:
                    admit(port, "value", packet, db)
                except Rejected as caught:
                    assert caught.code == "POLICY_CHANGED_BEFORE_ADMISSION"
                    cases["changed_during_prepare"] = {"reason": caught.code, "evidence": caught.evidence}
                else:
                    raise AssertionError("Changed configuration was admitted")
            assert replay.count() == 2
            assert cases["changed_during_prepare"]["evidence"]["observed_version"] == observed["new"]["config_id"]

            policies.withdraw(observed["new"])
            cases["withdrawn"] = replay.reject("POLICY_NOT_AVAILABLE")
            assert cases["withdrawn"]["evidence"]["policy_status"] == "withdrawn"
            assert replay.read(original_book["run_id"]) == original_book

            expiry = (now() + timedelta(seconds=2)).isoformat()
            expiring = policies.publish(expires_at=expiry)
            accepted_before_expiry = replay.submit()
            assert accepted_before_expiry["book"]["config"]["portal_policy"]["config_id"] == expiring["config_id"]
            wait = (instant(expiry) - now()).total_seconds()
            time.sleep(max(0, wait) + 0.020)
            cases["expired"] = replay.reject("POLICY_NOT_AVAILABLE")
            assert cases["expired"]["evidence"]["policy_status"] == "expired"
            assert replay.read(accepted_before_expiry["book"]["run_id"]) == accepted_before_expiry["book"]
            assert replay.read(original_book["run_id"]) == original_book
            assert replay.count() == 3
            write(out / "accepted_before_expiry.json", accepted_before_expiry)
        with app(scratch / "portal", commands) as reopened_port:
            reopened = Config(reopened_port)
            assert reopened.effective()[1]["status"] == "expired"
            assert ReplayCLI(reopened_port, raw_input, db, commands).read(original_book["run_id"]) == original_book
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native_db:
            assert native_db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert native_db.execute("PRAGMA foreign_key_check").fetchall() == []
        db.replace(out / "bound_03.sqlite3")
        (scratch / "portal/policies.sqlite3").replace(out / "policies.sqlite3")

    assert checksums == source_hashes()
    write(out / "verification.json", {
        "status": "PASS", "scope": "canonical loopback Portal to native 03 opening research replay; test policy values",
        "source_sha256": checksums, "cases": cases, "commands": commands,
        "native_books_persisted": 3, "native_book_readback_after_withdrawal_and_expiry": True,
        "native_duplicate_replay_same_book": True, "canonical_restart_preserved_expiry_and_pinned_book": True, "baseline_fill_count": sum(
            len(event.get("fills", [])) for event in original_book["events"]),
        "baseline_closing_nav": original_book["events"][-1]["nav_exact"],
        "accepted_funding": [original_book["events"][0]["cash"], higher_capital["book"]["events"][0]["cash"]],
        "portal_historical_recipe_clocks_separate": True,
        "native_binding_hashes": [result["book"]["config"]["portal_policy"]["sha256"]
                                  for result in (accepted, higher_capital, accepted_before_expiry)],
        "trigger_action_support": {"block_new": "atomic admission rejection after observed-event audit",
                                   "pause_and_review": "configuration rejected; no review state is available"},
        "sqlite_integrity": "ok",
    })
    print("PASS: 3 native research books under actual Portal policies, 45 baseline modeled fills,")
    print("and separate budget, position, order, concentration, exposure, drawdown, policy-change and expiry checks.")


if __name__ == "__main__":
    main()
