"""Exercise the CLI, canonical Portal HTTP, and native 03 sequences on isolated SQLite."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import closing
from datetime import timedelta
from hashlib import sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import select
from shutil import copyfile
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from atomic_replay import CATALOG, HERE, PORTAL, PROJECT, Rejected, commit, engine, now, prepare, shared_store
from policy_replay import instant
from verify_wave6 import API, Config, app, write


MAP = HERE.parents[2]
WAVE7 = HERE.parent / "wave7"
NATIVE_BOOKS = {
    "Mom12m": MAP / "V1.2中控联调/historical_03_04_run_002/ledger.sqlite3",
    "AssetGrowth": MAP / "V1.2并行分派/selection/wave3/run_002/ledger.sqlite3",
}
TABLES = ("portfolio_runs", "portfolio_events", "replay_admissions", "replay_review_evidence")


class Scope(Config):
    def __init__(self, port, scope):
        super().__init__(port)
        self.scope = scope

    def get(self):
        with urlopen(f"{self.base}{API}?strategy={self.scope}", timeout=6) as response:
            return json.load(response)

    def effective(self):
        try:
            response = urlopen(f"{self.base}{API}/effective?strategy={self.scope}", timeout=6)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response)

    def write(self, state, action, **values):
        body = {"action": action, "strategy": self.scope, "expected_revision": state["revision"], **values}
        request = Request(self.base + API, data=json.dumps(body).encode(), headers=self.headers(state))
        with urlopen(request, timeout=6) as response:
            assert response.status == 201
            return json.load(response)

    def headers(self, state):
        return {"Content-Type": "application/json", "Origin": self.base, "X-Portal-CSRF": state["csrf_token"]}


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def counts(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return {name: db.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0] if name in tables else 0
                for name in TABLES}


def writer_probe(path):
    with closing(sqlite3.connect(path, timeout=0)) as db:
        try:
            db.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            assert error.sqlite_errorcode == sqlite3.SQLITE_BUSY, error
            return error.sqlite_errorname
    raise AssertionError("a second SQLite writer obtained the shared database")


def rejected(expected, callback, **evidence):
    try:
        callback()
    except Rejected as fault:
        assert fault.code == expected and evidence.items() <= fault.evidence.items(), fault
        return {"status": "rejected", "reason": fault.code, "evidence": fault.evidence}
    raise AssertionError(f"{expected} was not raised")


def withdraw_http(port, scope, state, active, transmitted):
    body = {"action": "withdraw", "strategy": scope.scope, "expected_revision": state["revision"],
            "active_id": active["config_id"], "confirmed": True}
    with closing(HTTPConnection("127.0.0.1", port, timeout=6)) as connection:
        connection.request("POST", API, json.dumps(body), scope.headers(state))
        transmitted.set()
        response = connection.getresponse()
        return response.status, json.load(response)


class Replay:
    def __init__(self, db, commands, catalog):
        self.db = db
        self.commands = commands
        self.catalog = catalog

    def packet(self, label):
        record = self.catalog[label]
        return PROJECT / record["packet"]["path"], record["packet"]["sha256"]

    def call(self, *args, expected=0, db=None):
        cmd = [sys.executable, "-B", str(HERE / "atomic_replay.py"), "--policy-db", str(db or self.db), *args]
        process = subprocess.run(cmd, capture_output=True, text=True, timeout=12)
        self.commands.append({"command": cmd, "exit_code": process.returncode, "stderr": process.stderr})
        assert process.returncode == expected, (cmd, process.stdout, process.stderr)
        return json.loads(process.stdout)

    def start(self, label, scope, *, expected=0, packet=None, db=None):
        path, value = packet or self.packet(label)
        return self.call("start", "--packet", str(path), "--packet-sha256", value,
                         "--policy-scope", scope, expected=expected, db=db)

    def prepare(self, label, scope):
        return prepare(shared_store(self.db), *self.packet(label), scope)

    def read(self, run_id, *, db=None):
        return self.call("read", "--run-id", run_id, db=db)


def originals(catalog, inputs):
    books = {}
    for label, row in catalog.items():
        packet, receipt = (PROJECT / row[key]["path"] for key in ("packet", "controller_history_receipt"))
        assert inputs[str(packet)] == row["packet"]["sha256"]
        assert inputs[str(receipt)] == row["controller_history_receipt"]["sha256"]
        source = json.loads(receipt.read_bytes())["history"]["original_ledger"]
        assert source == engine.load_book(NATIVE_BOOKS[label], row["source_run_id"])
        assert engine.hash_body(json.loads(packet.read_bytes())) == row["source_run_id"]
        books[label] = source
    return books


def checked_book(readback, label, policy, row, baseline):
    admission = readback["admission"]
    book = readback["book"]
    native = book["config"]
    provenance = admission["research_packet"]
    assert admission["policy_id"] == policy["config_id"] and admission["strategy"] == policy["strategy_id"]
    assert native["portal_policy"]["configuration"] == policy and native["portal_policy"]["research_packet"] == provenance
    assert native["strategy_id"] == row["experiment_id"] == provenance["historical_experiment_id"]
    assert provenance["policy_scope"] == policy["strategy_id"] and provenance["scope"] == "historical_research_only"
    assert provenance["source_run_id"] == baseline["run_id"] and native["account_id"] == baseline["config"]["account_id"]
    assert provenance["packet_sha256"] == row["packet"]["sha256"]
    assert native["effective_at"] == baseline["config"]["effective_at"]
    assert book["events"] == baseline["events"]
    last = book["events"][-1]
    return {"experiment": label, "native_experiment_id": native["strategy_id"],
            "policy_scope": policy["strategy_id"], "policy_id": policy["config_id"], "run_id": book["run_id"],
            "source_run_id": baseline["run_id"], "source_end": last["as_of"], "identical_native_events": len(book["events"]),
            "modeled_fills": sum(len(event.get("fills", [])) for event in book["events"]),
            "closing_usd": last["nav_exact"], "fees_usd": last["fees_to_date"], "admitted_at": admission["admitted_at"]}


def check_races(replay, scope, port):
    store = shared_store(replay.db)
    old_counts = counts(replay.db)
    prior = scope.publish()
    plan = replay.prepare("AssetGrowth", scope.scope)
    withdrew = scope.withdraw(prior)
    denial = rejected("POLICY_NOT_AVAILABLE", lambda: commit(store, plan), policy_status="withdrawn")
    assert counts(replay.db) == old_counts
    read_after = {"withdraw_first": {"canonical_withdrawal": withdrew, "result": denial, "unchanged_rows": old_counts}}

    prior = scope.publish()
    plan = replay.prepare("AssetGrowth", scope.scope)
    newer = scope.publish(max_order_qty="999")
    denial = rejected("POLICY_VERSION_CHANGED", lambda: commit(store, plan),
                      prepared_version=prior["config_id"], observed_version=newer["config_id"])
    assert counts(replay.db) == old_counts
    read_after["replacement_first"] = {"result": denial, "unchanged_rows": old_counts}

    staged, finish, transmitted = Event(), Event(), Event()

    def wait_after_staging():
        staged.set()
        assert finish.wait(6)

    plan = replay.prepare("AssetGrowth", scope.scope)
    state = scope.get()
    with ThreadPoolExecutor(2) as pool:
        admission_future = pool.submit(commit, store, plan, before_final_check=wait_after_staging)
        try:
            assert staged.wait(4) and counts(replay.db) == old_counts
            probe = writer_probe(replay.db)
            http = pool.submit(withdraw_http, port, scope, state, newer, transmitted)
            assert transmitted.wait(3)
            try:
                http.result(timeout=0.2)
            except TimeoutError:
                blocked = True
            else:
                blocked = False
        finally:
            finish.set()
        admission = admission_future.result(timeout=6)["admission"]
        status, withdrawal = http.result(timeout=6)
    assert blocked and status == 201 and instant(admission["admitted_at"]) < instant(withdrawal["saved_at"])
    assert counts(replay.db) == {**old_counts, "portfolio_runs": old_counts["portfolio_runs"] + 1,
                                "portfolio_events": old_counts["portfolio_events"] + len(plan.events),
                                "replay_admissions": old_counts["replay_admissions"] + 1}
    read_after["commit_first"] = {"probe": probe, "http_waited": blocked, "http_status": status,
                                  "withdrawal": withdrawal, "uncommitted_rows_hidden": old_counts,
                                  "admission": admission}
    return read_after, replay.read(admission["run_id"])


def check_crash(replay, scope, commands):
    scope.publish()
    before = counts(replay.db)
    args = [sys.executable, "-B", str(Path(__file__).resolve()), "--stage-and-kill", str(replay.db),
            *map(str, replay.packet("AssetGrowth")), scope.scope]
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True) as process:
        try:
            readable, _, _ = select.select([process.stdout], [], [], 6)
            assert readable and process.stdout.readline() == "NATIVE_AND_ADMISSION_STAGED\n"
            assert writer_probe(replay.db) == "SQLITE_BUSY" and counts(replay.db) == before
        finally:
            process.kill()
            _, err = process.communicate(timeout=6)
            commands.append({"command": args, "exit_code": process.returncode,
                             "intentional": "SIGKILL after staging before final checks", "stderr": err})
    assert process.returncode == -9 and counts(replay.db) == before
    return {"worker_exit_code": -9, "rows_after_rollback": before}


def check_duplicate_writers(replay, label, scope):
    store = shared_store(replay.db)
    plan = replay.prepare(label, scope)
    before = counts(replay.db)
    staged, finish, waiting = Event(), Event(), Event()

    def wait_after_staging():
        staged.set()
        assert finish.wait(6)

    def retry():
        waiting.set()
        return commit(store, plan)

    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(commit, store, plan, before_final_check=wait_after_staging)
        try:
            assert staged.wait(4) and writer_probe(replay.db) == "SQLITE_BUSY"
            second = pool.submit(retry)
            assert waiting.wait(3)
            try:
                second.result(timeout=0.15)
            except TimeoutError:
                pass
            else:
                raise AssertionError("duplicate committed before the first writer finished")
        finally:
            finish.set()
        opened, repeated = first.result(6), second.result(6)
    assert not opened["replayed"] and repeated["replayed"] and opened["admission"] == repeated["admission"]
    after = counts(replay.db)
    assert after == {**before, "portfolio_runs": before["portfolio_runs"] + 1,
                     "portfolio_events": before["portfolio_events"] + len(plan.events),
                     "replay_admissions": before["replay_admissions"] + 1}
    return opened, {"before": before, "after": after, "deduplicated_run_id": opened["admission"]["run_id"]}


def stage_and_kill(db, packet, value, scope):
    def awaiting_parent():
        print("NATIVE_AND_ADMISSION_STAGED", flush=True)
        raise SystemExit(sys.stdin.read() or 1)

    store = shared_store(db)
    commit(store, prepare(store, packet, value, scope), before_final_check=awaiting_parent)


def verify(out):
    out = Path(out).resolve()
    assert out.is_relative_to(HERE)
    out.mkdir(parents=True, exist_ok=True)
    manifest = json.loads(CATALOG.read_bytes())
    catalog = {row["experiment_id"].rsplit(":", 1)[-1]: row for row in manifest["packets"].values()}
    legacy_db = WAVE7 / "validation/policies.sqlite3"
    legacy_fixture = WAVE7 / "validation/canonical_commit_first.json"
    source_files = [CATALOG, legacy_db, legacy_fixture, WAVE7 / "atomic_replay.py", *NATIVE_BOOKS.values(),
                    Path(engine.__file__), PORTAL / "serve.py", PORTAL / "domains/user_config/store.py",
                    PORTAL / "domains/user_config/routes.py"]
    source_files.extend(PROJECT / row[field]["path"] for row in catalog.values()
                        for field in ("packet", "controller_history_receipt"))
    inputs = {str(path): digest(path) for path in source_files}
    baseline = originals(catalog, inputs)
    commands, cases, accepted = [], {}, []
    with TemporaryDirectory(dir=out) as temp:
        state = Path(temp) / "portal"
        replay = Replay(state / "policies.sqlite3", commands, catalog)
        legacy_copy = Path(temp) / "legacy/policies.sqlite3"
        legacy_copy.parent.mkdir()
        copyfile(legacy_db, legacy_copy)
        old_read = json.loads(legacy_fixture.read_bytes())
        assert replay.read(old_read["admission"]["run_id"], db=legacy_copy) == old_read
        assert digest(legacy_copy) == inputs[str(legacy_db)]
        cases["wave7_legacy_readback"] = {"run_id": old_read["admission"]["run_id"], "identical": True}

        with app(state, commands) as port:
            scopes = {scope: Scope(port, scope) for scope in ("value", "short_term", "combined")}
            policies = {scope: surface.publish() for scope, surface in scopes.items()}
            for label, scope in (("Mom12m", "value"), ("AssetGrowth", "value"), ("AssetGrowth", "short_term")):
                if scope == "short_term":
                    opened, cases["parallel_identical_admission"] = check_duplicate_writers(replay, label, scope)
                else:
                    opened = replay.start(label, scope)
                assert opened["status"] == "accepted" and not opened["replayed"]
                repeated = replay.start(label, scope)
                assert repeated["replayed"] and repeated["admission"] == opened["admission"]
                readback = replay.read(opened["admission"]["run_id"])
                accepted.append(checked_book(readback, label, policies[scope], catalog[label], baseline[label]))
                write(out / f"{label}_{scope}.json", readback)
            assert accepted[0]["policy_id"] == accepted[1]["policy_id"]
            assert len({row["run_id"] for row in accepted}) == 3
            before_denials = counts(replay.db)
            cases["denials"] = {}
            for label, scope in (("Mom12m", "short_term"), ("Mom12m", "combined"), ("AssetGrowth", "combined")):
                assert scopes[scope].effective()[0] == 200
                denied = replay.start(label, scope, expected=2)
                assert denied["reason"] == "PACKET_POLICY_SCOPE_NOT_APPROVED"
                cases["denials"][f"{label}/{scope}"] = denied
            path, value = replay.packet("Mom12m")
            tampered = Path(temp) / "tampered.json"
            tampered.write_bytes(path.read_bytes() + b" ")
            for label, scope, packet, expected in [
                ("digest", "value", (tampered, value), "PACKET_SHA256_MISMATCH"),
                ("freshly_hashed_unknown_packet", "value", (tampered, digest(tampered)), "HISTORICAL_PACKET_NOT_APPROVED"),
                ("research_id_is_not_a_scope", catalog["Mom12m"]["experiment_id"], (path, value), "UNSUPPORTED_POLICY_SCOPE"),
            ]:
                denial = replay.start("Mom12m", scope, packet=packet, expected=2)
                assert denial["reason"] == expected
                cases["denials"][label] = denial
            assert counts(replay.db) == before_denials
            args = [sys.executable, "-B", str(HERE / "atomic_replay.py"), "--policy-db", str(replay.db),
                    "start", "--packet", str(path), "--packet-sha256", value]
            omitted = subprocess.run(args, capture_output=True, text=True, timeout=12)
            assert omitted.returncode == 2 and "--policy-scope" in omitted.stderr and not omitted.stdout
            assert counts(replay.db) == before_denials
            commands.append({"command": args, "exit_code": omitted.returncode, "stderr": omitted.stderr})
            cases["denials"]["policy_scope_required"] = {"exit_code": omitted.returncode}
            retired = replay.start("Mom12m", "value", db=legacy_db, expected=2)
            assert retired["reason"] == "ISOLATED_CANONICAL_POLICY_DATABASE_REQUIRED"
            cases["denials"]["original_outside_wave8"] = retired
            cases["denial_counts"] = before_denials
            race, after_withdrawal = check_races(replay, scopes["short_term"], port)
            assert after_withdrawal["book"]["events"] == baseline["AssetGrowth"]["events"]
            cases["races"] = race

            limit = now() + timedelta(seconds=2)
            active = scopes["short_term"].publish(expires_at=limit.isoformat())
            plan = replay.prepare("AssetGrowth", "short_term")
            before = counts(replay.db)
            pause = Event()
            expiry = rejected("POLICY_NOT_AVAILABLE",
                              lambda: commit(shared_store(replay.db), plan,
                                             before_final_check=lambda: pause.wait(max(0, (limit - now()).total_seconds()) + 0.03)),
                              policy_status="expired")
            assert counts(replay.db) == before
            cases["expired_inside_write"] = {"policy_id": active["config_id"], "result": expiry, "unchanged_rows": before}
            cases["crash"] = check_crash(replay, scopes["short_term"], commands)

        with app(state, commands) as port:
            assert Scope(port, "short_term").effective()[0] == 200
            assert replay.read(after_withdrawal["admission"]["run_id"]) == after_withdrawal
            recovered = replay.start("AssetGrowth", "short_term")
            repeated = replay.start("AssetGrowth", "short_term")
            assert not recovered["replayed"] and repeated["replayed"] and recovered["admission"] == repeated["admission"]
            cases["crash"]["recovery_run_id"] = recovered["admission"]["run_id"]
            cases["crash"]["repeat_added_zero"] = True
            current = Scope(port, "short_term")
            review_policy = current.publish(limit_action="pause_and_review")
            prevented = replay.start("AssetGrowth", "short_term", expected=2)
            assert prevented["reason"] == "MANUAL_REVIEW_REQUIRED"
            review = prevented["review"]
            assert review["policy_id"] == review_policy["config_id"] and review["human_decision"] is None
            assert review["execution_permitted"] is False and review["research_packet"]["policy_scope"] == "short_term"
            assert replay.start("AssetGrowth", "short_term", expected=2) == prevented
            assert replay.call("reviews")["items"] == [review]
            cases["review"] = review
        with closing(sqlite3.connect(replay.db.as_uri() + "?mode=ro", uri=True)) as db:
            assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
            assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        final = counts(replay.db)
        assert final == dict(zip(TABLES, (5, 40, 5, 1))), final
        copyfile(replay.db, out / "policies.sqlite3")
    assert originals(catalog, inputs) == baseline
    assert all(digest(Path(path)) == value for path, value in inputs.items())
    result = {"status": "PASS", "verified_at_melbourne": now().astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
              "inputs_sha256_before_and_after": inputs, "accepted": accepted, "cases": cases, "commands": commands,
              "database_final_counts": final, "sqlite_integrity_check": "ok", "foreign_key_violations": 0}
    write(out / "verification.json", result)
    print(json.dumps({"status": result["status"], "accepted": accepted, "database_final_counts": final,
                      "verification": str(out / "verification.json")}, ensure_ascii=False))


if __name__ == "__main__":
    if sys.argv[1] == "--stage-and-kill":
        stage_and_kill(*sys.argv[2:])
    else:
        verify(sys.argv[1])
