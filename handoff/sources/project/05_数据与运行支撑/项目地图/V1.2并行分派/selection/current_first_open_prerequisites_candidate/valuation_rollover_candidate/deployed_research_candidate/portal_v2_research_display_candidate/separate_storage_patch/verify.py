"""Exercise the native localhost opportunity routes with genuine reviewed V2 inputs."""

from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
from threading import Barrier
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


HERE = Path(__file__).resolve().parent
PART = HERE.parents[5]
PROJECT = PART.parents[2]
PORTAL = PROJECT/"05_数据与运行支撑/Investment_OS_2.0"
DOMAIN = PORTAL/"domains/opportunities"
SOURCE_DB = PORTAL/"local/opportunities.sqlite3"
STOCK_FILES = {"store.py": "ce63498de926f645927b67dc7f08008c4cb62903e9bf0c87c9a609096d0ad001",
               "page.py": "74eb9e5dee77eb151390acd6414a770f79380b3e9869b078c51d1f80d69ec056"}
API = "/api/opportunities"
PAGE = "/apps/web/opportunities"
REPLAY = "research_replay"
MARK_AT = "2026-12-08T22:46:43.344531Z"
PREFIX = "xnas-replay-v2-"
REPLAY_TABLE = "opportunity_replay_version"
LOCAL_OPENER = build_opener(ProxyHandler({}))
LAUNCH = """from pathlib import Path
from types import ModuleType
import runpy, sys
stage, root = map(Path, sys.argv[1:3])
action = sys.argv[3]
sys.path.insert(0, str(root))
if stage.is_dir():
    from domains import opportunities
    opportunities.__path__ = [str(stage), *opportunities.__path__]
    for name in ('store', 'page'):
        source = root / 'domains/opportunities' / (name + '.py')
        module = ModuleType('domains.opportunities.' + name)
        module.__package__ = 'domains.opportunities'
        module.__file__ = str(source)
        sys.modules[module.__name__] = module
        setattr(opportunities, name, module)
        exec(compile((stage/source.name).read_bytes(), str(source), 'exec'), module.__dict__)
sys.argv[:4] = [str(root/'serve.py')]
if action == 'serve':
    runpy.run_path(sys.argv[0], run_name='__main__')
elif action == 'intake':
    from domains.opportunities.replay_intake import main
    main()
elif action == 'audit':
    import json
    from domains.opportunities import managed_open_evidence
    managed_open_evidence.managed_opening.LOCAL_STATE = Path(sys.argv[1])
    print(json.dumps(managed_open_evidence.audit_current(), ensure_ascii=False))
"""


class Links(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.hrefs = []
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.hrefs.append(dict(attrs).get("href", ""))


def file_sha(path):
    return sha256(path.read_bytes()).hexdigest()


def object_sha(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def earlier(clock):
    return (datetime.fromisoformat(clock)-timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")


def stamp():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def backup(destination):
    destination.parent.mkdir()
    with closing(sqlite3.connect(SOURCE_DB.as_uri()+"?mode=ro", uri=True)) as source, \
         closing(sqlite3.connect(destination)) as target:
        source.backup(target)


def table_state(path):
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as sql:
        original = sql.execute("SELECT * FROM opportunity_version ORDER BY card_id").fetchall()
        old_schema = sql.execute("SELECT sql FROM sqlite_schema WHERE name='opportunity_version'").fetchone()[0]
        replay = sql.execute("SELECT sql FROM sqlite_schema WHERE name=?", (REPLAY_TABLE,)).fetchone()
        rows = len(sql.execute("SELECT card_id FROM opportunity_replay_version").fetchall()) if replay else 0
    return {"legacy_rows": len(original), "legacy_row_sha256": object_sha(original),
            "legacy_table_sha256": sha256(old_schema.encode()).hexdigest(),
            "replay_table_exists": replay is not None, "replay_rows": rows}


def argv(stage, action, *options):
    return [sys.executable, "-B", "-c", LAUNCH, str(stage), str(PORTAL), action, *map(str, options)]


@contextmanager
def serve(stage, state, log):
    with log.open("wb") as out:
        proc = subprocess.Popen(argv(stage, "serve", "--port", "0", "--state-dir", state), cwd=PORTAL,
                                stdout=out, stderr=subprocess.STDOUT)
        try:
            for _ in range(100):
                lines = log.read_text().splitlines()
                if lines and lines[0].startswith("Investment OS: http://127.0.0.1:"):
                    yield lines[0].split("Investment OS: ", 1)[1].removesuffix("/apps/web/")
                    break
                if proc.poll() is not None:
                    raise RuntimeError(lines)
                time.sleep(0.05)
            else:
                raise RuntimeError("Loopback Portal never bound")
        finally:
            proc.terminate()
            proc.wait(timeout=12)


def verify(output):
    stage = output/"overlay"
    stage.mkdir()
    for file, expected in STOCK_FILES.items():
        assert file_sha(DOMAIN/file) == expected
        copyfile(DOMAIN/file, stage/file)
    subprocess.run(["patch", "--silent", "-p1", "-i", str(HERE/"portal_replay.diff")], cwd=stage, check=True)
    for file in ("replay_intake.py", "DISPLAY_SOURCE_REVIEW.json"):
        copyfile(HERE/file, stage/file)
    base_state, state = output/"before", output/"candidate"
    old_db, db = base_state/SOURCE_DB.name, state/SOURCE_DB.name
    protected = [SOURCE_DB, PORTAL/"local/data_support/quote_batches.sqlite3", DOMAIN/"current_intake.py",
                 DOMAIN/"routes.py", DOMAIN/"managed_open_evidence.py", PORTAL/"serve.py", *(DOMAIN/f for f in STOCK_FILES)]
    real_before = {str(item.relative_to(PROJECT)): file_sha(item) for item in protected}
    backup(old_db)
    backup(db)
    table_before = table_state(db)
    assert not table_before["replay_table_exists"]
    now = stamp()
    proof = json.loads((HERE/"DISPLAY_SOURCE_REVIEW.json").read_bytes())
    reviewed_at = proof["reviewed_at"]
    cutoff = json.loads((PROJECT/proof["cards"]["WMT"]["snapshot"]["path"]).read_bytes())["as_of"]
    checks = []

    def fetch(label, base, path=API, status=200, **query):
        address = base+path+("?"+urlencode(query) if query else "")
        try:
            reply = LOCAL_OPENER.open(address, timeout=8)
        except HTTPError as error:
            reply = error
        with reply:
            body = reply.read()
            assert reply.code == status, (label, reply.code, body[:1200])
            kind = reply.headers["Content-Type"]
        checks.append({"name": label, "request": address, "http_status": status,
                       "payload_sha256": sha256(body).hexdigest()})
        return json.loads(body) if "json" in kind else body.decode()

    def command(source, action, *options, code=0):
        result = subprocess.run(argv(source, action, *options), cwd=PORTAL, capture_output=True, timeout=15)
        assert result.returncode == code, result.stderr.decode()
        return json.loads(result.stdout)

    same_cutoff = {"as_of": now, "known_as_of": now}
    with serve(output/"none", base_state, output/"original-http.log") as original:
        unchanged = {scope: fetch("before_"+scope, original, scope=scope, **same_cutoff)
                     for scope in ("historical", "current", "synthetic")}
        v1_old_audit = command(output/"none", "audit", base_state)
    with serve(stage, state, output/"candidate-http.log") as local:
        landing = fetch("normal_opportunity_html", local, PAGE)
        assert PAGE+"?scope=research_replay" in Links(landing).hrefs
        assert "研究回放" in landing and "真实公告案例" in landing
        assert not fetch("no_explicit_intake", local, scope=REPLAY)["items"]
        no_detail = fetch("unregistered_detail", local, API+"/"+PREFIX+"wmt-value", 404, scope=REPLAY)
        assert no_detail["error"] == "OPPORTUNITY_NOT_VISIBLE"
        assert table_state(db) == table_before
        ready = Barrier(3)

        def append_simultaneously(_):
            ready.wait(timeout=5)
            began_at = stamp()
            write = command(stage, "intake", "--state-dir", state)
            return {"began_at": began_at, "ended_at": stamp(), "result": write}

        with ThreadPoolExecutor(max_workers=3) as pool:
            attempts = list(pool.map(append_simultaneously, range(3)))
        assert max(row["began_at"] for row in attempts) < min(row["ended_at"] for row in attempts)
        assert sorted(row["result"]["inserted"] for row in attempts) == [0, 0, 4]
        created, = (row for row in attempts if row["result"]["inserted"] == 4)
        intake = created["result"]
        registered = intake["portal_first_available_at"]
        assert reviewed_at <= created["began_at"] <= registered <= created["ended_at"]
        assert all(row["result"] == {**intake, "inserted": row["result"]["inserted"]} for row in attempts)
        assert table_state(db) == {**table_before, "replay_table_exists": True, "replay_rows": 4}
        again = command(stage, "intake", "--state-dir", state)
        assert again == {**intake, "inserted": 0}
        for label, as_of, known in (("05_mark_register_is_not_card_cutoff", MARK_AT, registered),
                                    ("evidence_before_one_microsecond", earlier(cutoff), registered),
                                    ("before_source_review", cutoff, earlier(reviewed_at)),
                                    ("at_source_review_only", cutoff, reviewed_at),
                                    ("before_portal_register", cutoff, earlier(registered))):
            assert not fetch(label, local, scope=REPLAY, as_of=as_of, known_as_of=known)["items"]
        exact = {"scope": REPLAY, "as_of": cutoff, "known_as_of": registered}
        at = fetch("exact_portal_register", local, **exact)
        assert len(at["items"]) == 4
        assert set(intake["cards"]) == {row["key"] for row in at["items"]}
        release_html = fetch("replay_scope_html", local, PAGE, **exact)
        assert len([link for link in Links(release_html).hrefs if (PAGE+"/"+PREFIX) in link]) == 4
        for row in at["items"]:
            card, key = row["card"], row["key"]
            ref = proof["cards"][row["symbol"]]["cards"][card["path"]]
            source = PROJECT/ref["path"]
            assert file_sha(source) == ref["sha256"] and card == json.loads(source.read_bytes())["card"]
            assert row["current_review_sha256"] == file_sha(HERE/"DISPLAY_SOURCE_REVIEW.json")
            assert row["portal_imported_at"] == row["replay_registered_at"] == registered
            assert row["replay_reviewed_at"] == reviewed_at and row["display_status"] == "insufficient_evidence"
            assert card["execution_eligible"] is False and row["can_create_execution_target"] is False
            assert card["close_reference"]["project_05_registered_at"] == MARK_AT
            assert card["close_reference"]["session_date"] == "2026-12-08" and card["firm_ask"] is None
            detail = fetch(key+"_api", local, API+"/"+key, **exact)
            assert detail["items"] == [row]
            html = fetch(key+"_html", local, PAGE+"/"+key, **exact)
            assert all(value in html for value in ("证据不足", "可执行报价", "仅供估值", MARK_AT, reviewed_at,
                       registered, card["close_reference"]["mark_sha256"], "均无登记"))
        for scope, prior in unchanged.items():
            assert fetch("preserved_"+scope, local, scope=scope, **same_cutoff) == prior
        native_audit = command(stage, "audit", state)
        for field in ("versions_by_scope", "current_display_only", "execution_eligible_display_rows",
                      "exported_decisions", "independently_pinned_research_cases"):
            assert native_audit[field] == v1_old_audit[field]
        illegal = fetch("future_replay_known_cutoff", local, API, 400, scope=REPLAY, known_as_of="2099-01-01T00:00:00Z")
        assert illegal["error"] == "CURRENT_OPPORTUNITY_CUTOFF_IN_FUTURE"
        wrong_tab = fetch("replay_key_hidden_from_history", local, API+"/"+PREFIX+"wmt-value", 404, scope="historical")
        assert wrong_tab["error"] == "OPPORTUNITY_NOT_VISIBLE"

        pinned = stage/"DISPLAY_SOURCE_REVIEW.json"
        original_review = pinned.read_bytes()
        pinned.write_bytes(original_review+b"\n")
        assert fetch("wrong_review_digest", local, API, 409, **exact)["error"] == "OPPORTUNITY_INTEGRITY_MISMATCH"
        assert command(stage, "intake", "--state-dir", state, code=2)["reason"] == "SOURCE_FILE_HASH_MISMATCH"
        pinned.write_bytes(original_review)

        with closing(sqlite3.connect(db)) as sql, sql:
            rows = sql.execute("SELECT * FROM opportunity_replay_version").fetchall()
            saved_id, _, saved_key, _, _, _, raw = rows[0]
            altered = json.loads(raw)
            altered["card"]["execution_eligible"] = True
            sql.execute("UPDATE opportunity_replay_version SET body=?,model_fingerprint=? WHERE card_id=?",
                        (json.dumps(altered, ensure_ascii=False), object_sha(altered), saved_id))
        assert fetch("modified_card_resealed_in_sqlite", local, API+"/"+saved_key, 409, **exact)["error"] == (
            "OPPORTUNITY_INTEGRITY_MISMATCH")

        def restore(sql):
            sql.execute("DELETE FROM opportunity_replay_version")
            sql.executemany("INSERT INTO opportunity_replay_version VALUES(?,?,?,?,?,?,?)", rows)

        with closing(sqlite3.connect(db)) as sql, sql:
            restore(sql)
            early = earlier(reviewed_at)
            for raw_row in rows:
                altered = json.loads(raw_row[6])
                altered["replay_registered_at"] = early
                sql.execute("UPDATE opportunity_replay_version SET imported_at=?,body=?,model_fingerprint=? WHERE card_id=?",
                            (early, json.dumps(altered, ensure_ascii=False), object_sha(altered), raw_row[0]))
        assert fetch("backdated_before_review", local, API, 409, **exact)["error"] == "OPPORTUNITY_INTEGRITY_MISMATCH"

        with closing(sqlite3.connect(db)) as sql, sql:
            restore(sql)
            sql.execute("DELETE FROM opportunity_replay_version WHERE card_id=?", (saved_id,))
        valid_remaining = next(row["key"] for row in at["items"] if row["key"] != saved_key)
        assert fetch("partial_set_refused_even_in_detail", local, API+"/"+valid_remaining, 409, **exact)["error"] == (
            "OPPORTUNITY_INTEGRITY_MISMATCH")
        with closing(sqlite3.connect(db)) as sql, sql:
            restore(sql)
        assert fetch("restored_verified_cards", local, **exact) == at
        after_registration_cutoff = {"as_of": registered, "known_as_of": registered}
        at_registration_legacy = {scope: fetch("at_registration_new_reader_"+scope, local,
                                                scope=scope, **after_registration_cutoff)
                                  for scope in unchanged}
    populated = table_state(db)
    assert populated == {**table_before, "replay_table_exists": True, "replay_rows": 4}
    with serve(output/"none", state, output/"rollback-real-old-http.log") as rollback:
        for scope, payload in at_registration_legacy.items():
            got = fetch("rollback_same_populated_db_"+scope, rollback, scope=scope, **after_registration_cutoff)
            assert got == payload and all(not item["key"].startswith(PREFIX) for item in got["items"])
        assert len(at_registration_legacy["historical"]["items"]) == 4
        assert fetch("old_http_does_not_expose_replay_scope", rollback, API, 400, scope=REPLAY)["error"] == "INVALID_SCOPE"
        assert fetch("old_http_detail_does_not_expose_v2", rollback, API+"/"+PREFIX+"wmt-value", 404,
                     scope="historical", **after_registration_cutoff)["error"] == "OPPORTUNITY_NOT_VISIBLE"
        original_audit_after = command(output/"none", "audit", state)
        for field in ("versions_by_scope", "current_display_only", "execution_eligible_display_rows", "exported_decisions"):
            assert original_audit_after[field] == v1_old_audit[field]
    assert table_state(db) == populated
    assert all(file_sha(PROJECT/path) == expected for path, expected in real_before.items())
    result = {"status": "SEPARATE_REPLAY_TABLE_ROLLBACK_VALIDATED_AGAINST_OLD_NATIVE_HTTP", "actual_tested_at": stamp(),
              "05_registered_at": MARK_AT, "01_evidence_cutoff": cutoff, "reviewed_at": reviewed_at,
              "isolated_first_registered_at": registered, "cards": intake["cards"], "v1_current_rows": len(unchanged["current"]["items"]),
              "historical_rows": len(unchanged["historical"]["items"]), "synthetic_rows": len(unchanged["synthetic"]["items"]),
              "sqlite_before": table_before, "sqlite_after_old_reader": populated,
              "concurrent_intakes": attempts, "old_reader_tested_on_same_populated_db_at": registered,
              "http_checks": checks, "production_files_unchanged": real_before,
              "review_proof_sha256": file_sha(HERE/"DISPLAY_SOURCE_REVIEW.json"),
              "candidate_patch_sha256": file_sha(HERE/"portal_replay.diff"), "formal_targets": 0, "orders": 0}
    (output/"RESULT.json").write_text(json.dumps(result, ensure_ascii=False, indent=2)+"\n")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", help="New run-* folder under this candidate")
    name = parser.parse_args().output
    if not name.startswith("run-") or Path(name).name != name:
        parser.error("choose a new run-* folder")
    output = HERE/name
    output.mkdir()
    verify(output)
