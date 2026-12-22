"""Persistent local research jobs. The simulation account and ledger stay read-only."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import fcntl
from hashlib import sha256
import json
import os
from domains.control.storage import STATE as PORTAL_STATE, guard, verify_state, check_database
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
from threading import RLock

from ..user_config.store import PolicyError, check
from .registry import OPERATIONS, PACKAGE_ENVIRONMENTS, PACKAGE_TOOLS, TOOLS, TRACKABLE_OPERATIONS


PROJECT = Path(__file__).resolve().parents[4]
WORKER = PROJECT / "tools/v12_research_integrations/worker.py"
PYTHON = PROJECT / ".venv-qlib/bin/python"
LOCAL = PORTAL_STATE
IDENTIFIER = re.compile(r"[a-f0-9]{32}")


def tool_python(tool):
    if tool not in PACKAGE_TOOLS or tool == "mlflow":
        return PYTHON
    environment = PACKAGE_ENVIRONMENTS.get(tool, "nonfactor-integration")
    return LOCAL / environment / "venv/bin/python"


def now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def canonical(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))


def digest(value):
    return sha256(canonical(value).encode()).hexdigest()


def outcome_unknown(job):
    # Older writers recorded timeouts and unverified receipts as failures.
    return (job["status"] == "interrupted" or job["error"] == "OUTCOME_UNKNOWN"
            or (job["status"] == "cancelled" and job["started_at"] is not None)
            or (job["status"] == "failed" and job["error"] in {
                None, "INTEGRATION_JOB_TIMEOUT", "INTEGRATION_RESULT_REJECTED", "INTEGRATION_WORKER_FAILED"}))


def validate_params(operation, params):
    check(isinstance(params, dict), "INVALID_INTEGRATION_INPUT", 400)
    allowed = {"knowledge.search": {"query", "as_of"}, "quantstats.replay": {"as_of"},
               "vibe.cashflow": {"source_job_id", "growth_pct", "discount_pct"},
               "pandera.snapshot": {"as_of"}, "mlflow.archive": {"source_job_id"},
               "pandera.policy": {"strategy", "source_config_id"},
               "exchange_calendars.preview": {"as_of"}, "edgartools.filings": {"as_of", "symbol"},
               "apprise.preview": {"as_of"}}.get(operation, set())
    check(set(params) <= allowed, "UNKNOWN_INTEGRATION_INPUT", 400)
    for key, value in params.items():
        check(isinstance(value, str) and value.strip() and len(value) <= 200 and value.isprintable(),
              "INVALID_INTEGRATION_INPUT", 400)
        if key == "as_of":
            try:
                at = datetime.fromisoformat(value)
                valid = at.utcoffset() is not None
            except ValueError:
                valid = False
            check(valid, "INVALID_INTEGRATION_CUTOFF", 400)
    if operation == "edgartools.filings":
        from .edgar_source import ISSUERS

        check(params.get("symbol", "MARA") in ISSUERS, "SEC_ISSUER_NOT_IN_REVIEWED_SET", 400)
    if operation == "mlflow.archive":
        check(IDENTIFIER.fullmatch(params.get("source_job_id", "")), "INVALID_TRACKING_SOURCE_JOB", 400)
    if operation == "vibe.cashflow":
        check(IDENTIFIER.fullmatch(params.get("source_job_id", "")), "INVALID_CASHFLOW_SOURCE_JOB", 400)
        for field in ("growth_pct", "discount_pct"):
            check(re.fullmatch(r"-?[0-9]{1,3}(?:\.[0-9]{1,4})?", params.get(field, "")),
                  "INVALID_CASHFLOW_SCENARIO_RATE", 400)
        check(Decimal(params["growth_pct"]) > -100 and Decimal(params["discount_pct"]) >= 0,
              "INVALID_CASHFLOW_SCENARIO_RATE", 400)
    if operation == "pandera.policy":
        from ..user_config.store import strategy_key
        from ..user_config.validation_source import POLICY_ID

        strategy_key(params.get("strategy"))
        check(POLICY_ID.fullmatch(params.get("source_config_id", "")), "INVALID_POLICY_VALIDATION_SOURCE", 400)
    return params


class JobReader:
    """No DDL, ownership lock, thread pool or recovery on a read path."""

    def __init__(self, state):
        self.state = Path(state)
        self.root = self.state / "research-integrations"
        self.db = self.root / "jobs.sqlite3"

    def verify(self):
        verify_state(self.state)
        if self.root.is_symlink() or self.db.is_symlink():
            raise ValueError("INTEGRATION_STORE_MUST_BE_LOCAL")

    @contextmanager
    def connection(self):
        self.verify()
        check_database(self.db)
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA query_only=ON")
            yield db

    def row(self, row, include_artifact=False):
        if row is None:
            return None
        value = dict(row)
        value["params"] = json.loads(value["params"])
        artifact = value.pop("artifact")
        reusable = value["operation"] in TRACKABLE_OPERATIONS or value["operation"] == "edgartools.filings"
        if artifact is not None and (include_artifact or reusable):
            try:
                if sha256(artifact.encode()).hexdigest() != value["artifact_sha256"]:
                    raise ValueError("INTEGRATION_ARTIFACT_CHANGED")
                payload = json.loads(artifact)
            except ValueError:
                if include_artifact:
                    raise
                value["source_verified"] = False
                return value
            if reusable:
                from .tracking_source import verified_result

                value["source_verified"] = verified_result(value, payload, jobs_root=self.root)
            if include_artifact:
                value["artifact"] = payload
        return value

    def latest(self):
        with self.connection() as db:
            return [self.row(entry) for entry in db.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT 100")]

    def get(self, identifier):
        check(isinstance(identifier, str) and IDENTIFIER.fullmatch(identifier), "INVALID_INTEGRATION_JOB", 400)
        with self.connection() as db:
            entry = db.execute("SELECT * FROM jobs WHERE id=?", (identifier,)).fetchone()
            check(entry is not None, "INTEGRATION_JOB_NOT_FOUND", 404)
            return self.row(entry, include_artifact=True)

    def settings(self):
        with self.connection() as db:
            disabled = {row[0] for row in db.execute("SELECT tool FROM disabled")}
        return {key: {"repo": repo, "commit": commit, "license": license_id, "enabled": key not in disabled,
                      "environment_present": self.environment_present(key),
                      "operations": [job for job in OPERATIONS if job.startswith(key + ".")]}
                for key, (repo, commit, license_id) in TOOLS.items()}

    @staticmethod
    def environment_present(tool):
        if tool in PACKAGE_TOOLS:
            distribution = PACKAGE_TOOLS[tool].replace("-", "_")
            version = TOOLS[tool][1]
            signature = f"{distribution}-{version}.dist-info/METADATA"
            interpreter = tool_python(tool)
            return interpreter.is_file() and any(
                interpreter.parents[1].glob("lib/python*/site-packages/" + signature)
            )
        return PYTHON.is_file() and (PROJECT / "tools/four_project_sources" / tool / ".git").is_dir()

def initialize_jobs(state):
    reader = JobReader(state)
    reader.verify()
    reader.root.mkdir(mode=0o700, exist_ok=True)
    reader.verify()
    check_database(reader.db, create=True)
    with closing(sqlite3.connect(reader.db)) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS disabled (tool TEXT PRIMARY KEY, changed_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, operation TEXT NOT NULL, params TEXT NOT NULL,
                status TEXT NOT NULL, created_at TEXT NOT NULL, started_at TEXT,
                ended_at TEXT, error TEXT, artifact TEXT, artifact_sha256 TEXT);
            CREATE TABLE IF NOT EXISTS job_bindings (
                id TEXT PRIMARY KEY REFERENCES jobs(id), input_sha256 TEXT NOT NULL);
            """)


class Jobs(JobReader):
    def __init__(self, state):
        super().__init__(state)
        self.verify()
        if not self.db.is_file():
            raise FileNotFoundError("Initialize the jobs schema first")
        lock = self.root / ".owner.lock"
        if lock.is_symlink() or self.db.is_symlink():
            raise ValueError("INTEGRATION_STORE_MUST_BE_LOCAL")
        self.lease = os.fdopen(os.open(lock, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600), "w")
        try:
            fcntl.flock(self.lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.connection() as db:
                db.execute("SELECT input_sha256 FROM job_bindings LIMIT 0")
                self.mark_stopped(db)
            self.pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="research-job")
        except BaseException:
            self.lease.close()
            raise
        self.guard = RLock()
        self.processes = {}
        self.closed = False

    @contextmanager
    def connection(self):
        self.verify()
        check_database(self.db)
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=rw", uri=True, timeout=5)) as db, db:
            db.row_factory = sqlite3.Row
            yield db
            self.verify()

    @staticmethod
    def mark_stopped(db):
        db.execute("""UPDATE jobs SET status='not_started', ended_at=?, error='STOPPED_BEFORE_START'
                      WHERE status='queued' AND started_at IS NULL AND artifact IS NULL""", (now(),))
        db.execute("""UPDATE jobs SET status='interrupted', ended_at=?, error='OUTCOME_UNKNOWN'
                      WHERE status IN ('queued','running')""", (now(),))

    def _not_started(self, identifier, operation, params, error, started_at=None):
        """Only unwind this callback's claim or the matching unclaimed queue entry."""
        with self.connection() as db:
            db.execute("""UPDATE jobs SET status='not_started', started_at=NULL, ended_at=?, error=?
                          WHERE id=? AND operation=? AND params=? AND status=? AND started_at IS ?""",
                       (now(), error, identifier, operation, params,
                        "running" if started_at else "queued", started_at))

    def _enqueue(self, identifier, operation, params):
        """Called under guard after commit. A rejected callback cannot claim the row."""
        try:
            self.pool.submit(self.execute, identifier, operation, params)
        except Exception as exc:
            self._not_started(identifier, operation, params, "INTEGRATION_QUEUE_UNAVAILABLE")
            raise PolicyError("INTEGRATION_QUEUE_UNAVAILABLE", 503, (identifier,)) from exc
        return self.get(identifier)

    def _check_source(self, operation, params):
        if operation not in {"mlflow.archive", "vibe.cashflow"}:
            return
        source = self.get(json.loads(params)["source_job_id"])
        allowed = TRACKABLE_OPERATIONS if operation == "mlflow.archive" else {"edgartools.filings"}
        check(source["operation"] in allowed and source["status"] == "succeeded"
              and source.get("source_verified"), "INTEGRATION_SOURCE_UNVERIFIED", 409)
        if operation == "vibe.cashflow":
            from .cashflow_source import cashflow_issue

            issue = cashflow_issue(source["artifact"]["result"])
            if issue:
                raise PolicyError(issue, 409)

    def resume_queued(self, identifier):
        """Only never-started work may be explicitly requeued, with its saved inputs."""
        with self.guard:
            check(not self.closed, "INTEGRATION_QUEUE_CLOSED", 503)
            row = self.get(identifier)
            check(row["status"] == "not_started" and row["started_at"] is None
                  and row["artifact_sha256"] is None and not outcome_unknown(row),
                  "NOT_SAFE_TO_RESUME", 409)
            operation = row["operation"]
            check(operation in OPERATIONS, "UNKNOWN_INTEGRATION_OPERATION", 400)
            params = canonical(validate_params(operation, row["params"]))
            self._check_source(operation, params)
            check(not self._work_path(identifier).exists(), "INTEGRATION_WORK_ALREADY_EXISTS", 409)
            with self.connection() as db:
                binding = db.execute("SELECT input_sha256 FROM job_bindings WHERE id=?", (identifier,)).fetchone()
                check(binding is not None and binding[0] == digest([identifier, operation, params]),
                      "UNVERIFIED_OR_CHANGED_INPUT", 409)
                check(not db.execute("SELECT 1 FROM disabled WHERE tool=?",
                                     (operation.split(".", 1)[0],)).fetchone(), "INTEGRATION_DISABLED", 409)
                check(db.execute("SELECT count(*) FROM jobs WHERE status IN ('queued','running')").fetchone()[0] < 16,
                      "INTEGRATION_QUEUE_FULL", 429)
                updated = db.execute("""UPDATE jobs SET status='queued', ended_at=NULL, error=NULL
                    WHERE id=? AND status='not_started' AND started_at IS NULL AND params=? AND operation=?""",
                    (identifier, params, operation)).rowcount
                check(updated == 1, "NOT_SAFE_TO_RESUME", 409)
            return self._enqueue(identifier, operation, params)

    def set_enabled(self, tool, enabled):
        check(isinstance(tool, str) and tool in TOOLS and type(enabled) is bool, "INVALID_INTEGRATION_SETTINGS", 400)
        with self.guard, self.connection() as db:
            check(not self.closed, "INTEGRATION_QUEUE_CLOSED", 503)
            if enabled:
                db.execute("DELETE FROM disabled WHERE tool=?", (tool,))
            else:
                db.execute("INSERT INTO disabled VALUES (?,?) ON CONFLICT(tool) DO NOTHING", (tool, now()))
        return self.settings()[tool]

    def submit(self, operation, params, identifier=None):
        check(isinstance(operation, str) and operation in OPERATIONS, "UNKNOWN_INTEGRATION_OPERATION", 400)
        params = canonical(validate_params(operation, params))
        check(isinstance(identifier, str) and IDENTIFIER.fullmatch(identifier), "INVALID_INTEGRATION_JOB", 400)
        with self.guard:
            check(not self.closed, "INTEGRATION_QUEUE_CLOSED", 503)
            with self.connection() as db:
                entry = db.execute("SELECT * FROM jobs WHERE id=?", (identifier,)).fetchone()
                if entry:
                    check((entry["operation"], entry["params"]) == (operation, params),
                          "INTEGRATION_REQUEST_CONFLICT", 409)
                    return self.row(entry, include_artifact=True)
                self._check_source(operation, params)
                for prior in db.execute("""SELECT id,status,error,started_at FROM jobs WHERE operation=? AND params=?
                                           AND status IN ('interrupted','failed','cancelled')""", (operation, params)):
                    check(not outcome_unknown(prior), "NOT_SAFE_TO_RESUME", 409, (prior["id"],))
                tool = operation.split(".", 1)[0]
                check(db.execute("SELECT 1 FROM disabled WHERE tool=?", (tool,)).fetchone() is None,
                      "INTEGRATION_DISABLED", 409)
                active, = db.execute("SELECT COUNT(*) FROM jobs WHERE status IN ('queued','running')").fetchone()
                check(active < 16, "INTEGRATION_QUEUE_FULL", 429)
                db.execute("INSERT INTO jobs(id,operation,params,status,created_at) VALUES (?,?,?,'queued',?)",
                           (identifier, operation, params, now()))
                db.execute("INSERT INTO job_bindings VALUES (?,?)", (identifier, digest([identifier, operation, params])))
            return self._enqueue(identifier, operation, params)

    def cancel(self, identifier):
        with self.guard:
            check(not self.closed, "INTEGRATION_QUEUE_CLOSED", 503)
            entry = self.get(identifier)
            if entry["status"] in {"queued", "running"}:
                started = entry["status"] == "running"
                with self.connection() as db:
                    db.execute("UPDATE jobs SET status=?, ended_at=?, error=? WHERE id=? AND status=?",
                               ("interrupted" if started else "cancelled", now(),
                                "OUTCOME_UNKNOWN" if started else None, identifier, entry["status"]))
                child = self.processes.get(identifier)
                if child:
                    self.stop_child(child)
            return self.get(identifier)

    @staticmethod
    def stop_child(child):
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def _work_path(self, identifier):
        self.verify()
        work = self.root / "work" / identifier
        if not IDENTIFIER.fullmatch(identifier) or work.parent.is_symlink() or work.is_symlink():
            raise PolicyError("INTEGRATION_WORK_REDIRECTED", 409)
        return work

    @staticmethod
    def _input_error(db, identifier, operation, params):
        binding = db.execute("SELECT input_sha256 FROM job_bindings WHERE id=?", (identifier,)).fetchone()
        if not binding or binding[0] != digest([identifier, operation, params]):
            return "UNVERIFIED_OR_CHANGED_INPUT"
        if db.execute("SELECT 1 FROM disabled WHERE tool=?", (operation.split(".", 1)[0],)).fetchone():
            return "INTEGRATION_DISABLED"
        return None

    def execute(self, identifier, operation, params):
        claimed_at = None
        child = None
        artifact, error = None, "OUTCOME_UNKNOWN"
        try:
            with self.guard:
                if self.closed:
                    return
                with self.connection() as db:
                    db.execute("BEGIN IMMEDIATE")
                    problem = self._input_error(db, identifier, operation, params)
                    if problem:
                        db.execute("""UPDATE jobs SET status='not_started', ended_at=?, error=?
                                      WHERE id=? AND status='queued' AND started_at IS NULL AND operation=? AND params=?""",
                                   (now(), problem, identifier, operation, params))
                        return
                    started_at = now()
                    changed = db.execute("""UPDATE jobs SET status='running', started_at=?
                        WHERE id=? AND status='queued' AND started_at IS NULL AND operation=? AND params=?""",
                        (started_at, identifier, operation, params)).rowcount
                if not changed:
                    return
                claimed_at = started_at
                # The reviewed functions use injected local input. No provider credentials are inherited.
                env = {"PATH": os.defpath + ":/opt/homebrew/bin", "LC_CTYPE": "UTF-8",
                       "TIKTOKEN_CACHE_DIR": str(PROJECT / "tools/four_project_env/tokenizer-cache")}
                work = self._work_path(identifier)
                if work.exists():
                    raise ValueError("INTEGRATION_WORK_ALREADY_EXISTS")
                tool = operation.split(".", 1)[0]
                interpreter = tool_python(tool)
                env.update({k: v for k, v in guard.calculation_environment(work).items() if k in {"TMPDIR", "TMP", "TEMP"}})
                self._work_path(identifier)
                child = subprocess.Popen([str(interpreter), "-I", "-B", str(WORKER), operation, str(work)],
                                         cwd=self.root, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                         stderr=subprocess.PIPE, text=True, encoding="utf-8", start_new_session=True)
                self.processes[identifier] = child
            try:
                stdout, stderr = child.communicate(params, timeout=120)
            except subprocess.TimeoutExpired:
                self.stop_child(child)
                child.communicate()
                error = "INTEGRATION_JOB_TIMEOUT"
            else:
                with self.connection() as db:
                    if not db.execute("""SELECT 1 FROM jobs WHERE id=? AND status='running'
                                         AND started_at=? AND operation=? AND params=?""",
                                      (identifier, claimed_at, operation, params)).fetchone():
                        return
                    problem = self._input_error(db, identifier, operation, params)
                    if problem:
                        error = problem
                        return
                work = self._work_path(identifier)
                if child.returncode:
                    # Show safe error types and missing module names, never print subprocess logs or environment.
                    failure = stderr.strip().splitlines()[-1:] or [""]
                    match = re.fullmatch(r"ModuleNotFoundError: No module named '([a-zA-Z0-9_.]+)'", failure[0])
                    known = re.fullmatch(r"(?:ValueError|RuntimeError): ([A-Z0-9_]{5,100})", failure[0])
                    if match:
                        error = "INTEGRATION_DEPENDENCY_MISSING: " + match[1]
                    elif known:
                        error = known[1]
                    else:
                        error = "INTEGRATION_WORKER_FAILED"
                    work.mkdir(mode=0o700, exist_ok=True, parents=True)
                    with (work / "failure_type.txt").open("x", encoding="utf-8") as diagnostic:
                        diagnostic.write(f"exit={child.returncode}\n{error}\n")
                else:
                    from .accept import receive

                    envelope = json.loads(stdout)
                    artifact = canonical(receive(identifier, operation, json.loads(params), envelope,
                                                 jobs_root=self.root))
                    error = None
        except Exception as fault:
            redirected = isinstance(fault, PolicyError) and fault.code == "INTEGRATION_WORK_REDIRECTED"
            if claimed_at is None or (child is None and (isinstance(fault, FileNotFoundError) or redirected)):
                with self.guard:
                    if not self.closed:
                        reason = fault.code if redirected else "INTEGRATION_RUNTIME_UNAVAILABLE"
                        self._not_started(identifier, operation, params, reason, claimed_at)
                claimed_at = None
                return
            error = "INTEGRATION_RESULT_REJECTED"
            if child is not None and child.returncode is None:
                self.stop_child(child)
                child.wait(timeout=5)
        finally:
            if claimed_at is not None:
                with self.guard:
                    self.processes.pop(identifier, None)
                    if not self.closed:
                        status = "succeeded" if artifact else "failed"
                        if outcome_unknown({"status": status, "error": error}):
                            status = "interrupted"
                        with self.connection() as db:
                            # Receipt validation may outlive the binding. Check and commit atomically.
                            db.execute("BEGIN IMMEDIATE")
                            problem = self._input_error(db, identifier, operation, params)
                            if problem or error in ("UNVERIFIED_OR_CHANGED_INPUT", "INTEGRATION_DISABLED"):
                                status, error, artifact = "interrupted", problem or error, None
                            db.execute("""UPDATE jobs SET status=?, ended_at=?, error=?, artifact=?, artifact_sha256=?
                                          WHERE id=? AND status='running' AND started_at=? AND operation=? AND params=?""",
                                       (status, now(), error, artifact, sha256(artifact.encode()).hexdigest()
                                        if artifact else None, identifier, claimed_at, operation, params))

    def close(self):
        with self.guard:
            if self.closed:
                return
            self.closed = True
            children = list(self.processes.values())
        try:
            try:
                with self.connection() as db:
                    self.mark_stopped(db)
            finally:
                failure = None
                for child in children:
                    try:
                        self.stop_child(child)
                    except OSError as exc:
                        failure = exc
                if failure:
                    raise failure
        finally:
            try:
                self.pool.shutdown(wait=True, cancel_futures=True)
            finally:
                self.lease.close()
