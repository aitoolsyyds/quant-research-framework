"""Durable configuration, run history, corrections and as-of feedback for the Portal."""
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from performance import amount, build_report, document, instant, require, timestamp


def utc_now():
    return datetime.now(timezone.utc)


class PortalHistory:
    def __init__(self, path, clock=utc_now):
        self.path = Path(path).resolve()
        self.clock = clock
        self.clock_basis = "wall_clock_utc" if clock is utc_now else "injected_clock"

    @contextmanager
    def transaction(self, *, write=False):
        address = str(self.path) if write else self.path.as_uri() + "?mode=ro"
        with closing(sqlite3.connect(address, uri=not write)) as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if write:
                db.execute("""
                    CREATE TABLE IF NOT EXISTS portal_records (
                        kind TEXT, id TEXT, owner TEXT, body TEXT NOT NULL, digest TEXT NOT NULL,
                        PRIMARY KEY (kind, id)
                    ) WITHOUT ROWID
                """)
                db.execute("CREATE INDEX IF NOT EXISTS records_owner ON portal_records(kind, owner)")
            yield db

    def now(self):
        return timestamp(self.clock().isoformat())

    @staticmethod
    def read_record(db, kind, record_id, *, required=True):
        row = db.execute("SELECT body, digest FROM portal_records WHERE kind = ? AND id = ?",
                         (kind, record_id)).fetchone()
        if row is None:
            require(not required, "HISTORY_REFERENCE_MISSING")
            return None
        value = json.loads(row[0])
        require(document(value) == row, "HISTORY_HASH_MISMATCH")
        return value

    @classmethod
    def read_owner(cls, db, kind, owner):
        rows = db.execute("SELECT id FROM portal_records WHERE kind = ? AND owner = ? ORDER BY id",
                          (kind, owner))
        return [cls.read_record(db, kind, record_id) for (record_id,) in rows]

    @classmethod
    def put(cls, db, kind, record_id, owner, value):
        previous = cls.read_record(db, kind, record_id, required=False)
        if previous is not None:
            require(previous == value, "HISTORY_ID_CONTENT_CONFLICT")
            return previous
        db.execute("INSERT INTO portal_records VALUES (?, ?, ?, ?, ?)",
                   (kind, record_id, owner, *document(value)))
        return value

    def save_draft(self, config_id, settings):
        fields = ("account_id", "strategy_id", "currency", "budget", "max_order_qty", "max_positions")
        require(set(settings) == set(fields), "CONFIG_SETTINGS_INVALID")
        require(all(isinstance(settings[key], str) and settings[key]
                    for key in ("account_id", "strategy_id", "currency")), "CONFIG_SCOPE_REQUIRED")
        require(len(settings["currency"]) == 3 and settings["currency"].isascii()
                and settings["currency"].isalpha() and settings["currency"].isupper(), "CONFIG_CURRENCY_INVALID")
        require(amount(settings["budget"], "CONFIG_BUDGET_INVALID") > 0, "CONFIG_BUDGET_INVALID")
        require(amount(settings["max_order_qty"], "CONFIG_ORDER_QTY_INVALID") >= Decimal(0)
                and type(settings["max_positions"]) is int and settings["max_positions"] >= 0,
                "CONFIG_RISK_LIMIT_INVALID")
        body = {"config_id": config_id, "status": "draft", **settings}
        with self.transaction(write=True) as db:
            previous = self.read_record(db, "config", config_id, required=False)
            if previous is not None:
                require({key: value for key, value in previous.items() if key != "saved_at"} == body,
                        "HISTORY_ID_CONTENT_CONFLICT")
                return previous
            return self.put(db, "config", config_id, settings["account_id"], {**body, "saved_at": self.now()})

    def activate(self, config_id, draft_id, effective_at=None):
        requested_at = timestamp(effective_at) if effective_at is not None else None
        with self.transaction(write=True) as db:
            draft = self.read_record(db, "config", draft_id)
            require(draft["status"] == "draft", "ACTIVATION_REQUIRES_DRAFT")
            previous = self.read_record(db, "config", config_id, required=False)
            if previous is not None:
                require(previous["status"] == "effective" and previous["draft_id"] == draft_id
                        and (requested_at is None or previous["effective_at"] == requested_at), "HISTORY_ID_CONTENT_CONFLICT")
                return previous
            now = self.now()
            effective_at = requested_at or now
            require(instant(effective_at) >= instant(now), "CONFIG_EFFECTIVE_BEFORE_PUBLICATION")
            account_id, strategy_id = draft["account_id"], draft["strategy_id"]
            require(not any(item["status"] == "effective" and item["strategy_id"] == strategy_id
                            and item["effective_at"] == effective_at
                            for item in self.read_owner(db, "config", account_id)), "CONFIG_EFFECTIVE_TIME_CONFLICT")
            value = {**draft, "config_id": config_id, "draft_id": draft_id, "status": "effective",
                     "saved_at": now, "effective_at": effective_at}
            return self.put(db, "config", config_id, account_id, value)

    def config_history(self, account_id, strategy_id, at):
        decision_at = instant(at)
        with self.transaction() as db:
            configs = [item for item in self.read_owner(db, "config", account_id)
                       if item["strategy_id"] == strategy_id and instant(item["saved_at"]) <= decision_at]
            ordered = sorted(configs, key=lambda item: instant(item["saved_at"]))
            return {"as_of": timestamp(at), "versions": ordered,
                    "effective": self.effective_at(ordered, strategy_id, decision_at)}

    @staticmethod
    def effective_at(configs, strategy_id, at):
        eligible = [item for item in configs if item["strategy_id"] == strategy_id and item["status"] == "effective"
                    and instant(item["saved_at"]) <= instant(item["effective_at"]) <= at]
        return max(eligible, key=lambda item: instant(item["effective_at"]), default=None)

    def start_run(self, run_id, account_id, strategy_id, started_at, opportunity=None, source_run_id=None,
                  *, historical_replay=False):
        started = instant(started_at)
        require(started <= instant(self.now()), "RUN_START_IN_FUTURE")
        identity = {"run_id": run_id, "account_id": account_id, "strategy_id": strategy_id,
                    "started_at": timestamp(started_at), "opportunity": opportunity, "source_run_id": source_run_id}
        if historical_replay:
            require(source_run_id, "HISTORICAL_REPLAY_SOURCE_RUN_REQUIRED")
            identity["run_kind"] = "historical_replay"
        with self.transaction(write=True) as db:
            if opportunity is not None:
                require(instant(opportunity["decision_at"]) <= started, "OPPORTUNITY_NOT_YET_AVAILABLE")
            previous = self.read_record(db, "run", run_id, required=False)
            if previous is not None:
                require(previous.get("run_kind") == identity.get("run_kind")
                        and all(previous.get(key) == value for key, value in identity.items()),
                        "RUN_ID_CONTENT_CONFLICT")
                return previous
            configs = self.read_owner(db, "config", account_id)
            config = self.effective_at(configs, strategy_id, started)
            require(config, "EFFECTIVE_CONFIG_MISSING")
            run = {**identity, "config_id": config["config_id"], "config_sha256": document(config)[1]}
            return self.put(db, "run", run_id, account_id, run)

    def publish(self, run_id, ledger, source_ledger, benchmarks=None, *, supersedes=None):
        report = build_report(ledger, benchmarks)
        require(document(source_ledger)[1] == ledger["source_ledger_sha256"], "SOURCE_LEDGER_HASH_MISMATCH")
        with self.transaction(write=True) as db:
            run = self.read_record(db, "run", run_id)
            config = self.read_record(db, "config", run["config_id"])
            start, valuation = instant(run["started_at"]), instant(report["valuation_as_of"])
            if run.get("run_kind") == "historical_replay":
                require(report["scope"] == "historical_research_only" and valuation <= start,
                        "HISTORICAL_REPLAY_SOURCE_MISMATCH")
                self.verify_replay_source(run, config, ledger, source_ledger)
            else:
                require(start <= valuation, "HISTORICAL_BINDING_MISMATCH")
            require(document(config)[1] == run["config_sha256"] and report["account_id"] == run["account_id"]
                    and report["currency"] == config["currency"]
                    and ledger.get("execution_config_id", run["config_id"]) == run["config_id"],
                    "HISTORICAL_BINDING_MISMATCH")
            if "execution_config_sha256" in ledger:
                execution_config = {key: config[key] for key in (
                    "account_id", "strategy_id", "currency", "budget", "max_order_qty", "max_positions",
                    "status", "effective_at")}
                # 03 uses the frozen contract's ASCII canonical JSON.
                encoded = json.dumps(execution_config, sort_keys=True, separators=(",", ":"))
                require(sha256(encoded.encode()).hexdigest() == ledger["execution_config_sha256"],
                        "EXECUTION_CONFIG_CONTENT_MISMATCH")
            require(instant(report["first_input_complete_at"]) <= instant(self.now()), "REPORT_INPUTS_NOT_AVAILABLE")
            contents = {"report": report, "ledger_snapshot": ledger, "source_ledger": source_ledger,
                        "benchmark_inputs": benchmarks or {}}
            self.put(db, "report", report["report_id"], report["account_id"], contents)
        # The report and inputs have committed before their availability receipt is recorded.
        # A retry of an interrupted publication reuses the frozen contents.
        publication_id = document([run_id, report["report_id"]])[1]
        with self.transaction(write=True) as db:
            existing = self.read_record(db, "publication", publication_id, required=False)
            if existing is not None:
                require(existing["supersedes"] == supersedes, "CORRECTION_LINK_CONFLICT")
                return existing
            prior = self.read_owner(db, "publication", run_id)
            published_at = self.now()
            if not prior:
                require(supersedes is None, "ORIGINAL_REPORT_REQUIRED")
            else:
                amended = {item["supersedes"] for item in prior}
                head, = (item for item in prior if item["report_id"] not in amended)
                require(supersedes == head["report_id"], "CORRECTION_MUST_SUPERSEDE_CURRENT_REPORT")
                require(instant(published_at) > instant(head["feedback_available_at"]),
                        "CORRECTION_PUBLICATION_TIME_REGRESSION")
                old = self.read_record(db, "report", supersedes)["report"]
                require(report["event_upper_seq"] > old["event_upper_seq"]
                        and report["scope"] == old["scope"]
                        and report["valuation_basis"] == old["valuation_basis"]
                        and report["valuation_as_of"] == old["valuation_as_of"]
                        and report["valuations"][0]["at"] == old["valuations"][0]["at"],
                        "CORRECTION_SNAPSHOT_CONFLICT")
            require(instant(report["first_input_complete_at"]) <= instant(published_at), "REPORT_INPUTS_NOT_AVAILABLE")
            receipt = {"run_id": run_id, "report_id": report["report_id"], "supersedes": supersedes,
                       "last_verified_at": published_at, "feedback_available_at": published_at,
                       "availability_clock": self.clock_basis}
            return self.put(db, "publication", publication_id, run_id, receipt)

    @staticmethod
    def verify_replay_source(run, config, normalized, source):
        budget = amount(config["budget"], "REPLAY_BUDGET_INVALID")
        if source.get("source") == "03_HISTORICAL_STRATEGY_NETTING_REPLAY":
            funding = source["research_config"]["initial_cash_per_strategy"]
            events = source["events"]
            require(set(funding) == set(source["strategies"]) and len(funding) >= 2
                    and run["strategy_id"] == "combined:" + "+".join(sorted(funding))
                    and source["account_id"] == run["account_id"]
                    and events[-1]["ledger_id"] == normalized["source_ledger_id"] == run["source_run_id"]
                    and events[-1]["kind"] == "liquidate"
                    and sum(amount(value, "REPLAY_CASH_INVALID") for value in funding.values()) == budget
                    and all(len(event["account"]["positions"]) <= config["max_positions"] for event in events),
                    "HISTORICAL_REPLAY_SOURCE_MISMATCH")
            return
        execution = source.get("config", {})
        require(source.get("source") == "03_historical_portfolio_sqlite"
                and run["source_run_id"] == source.get("run_id")
                and run["strategy_id"] == execution.get("strategy_id")
                and amount(execution.get("starting_cash"), "REPLAY_CASH_INVALID") == budget
                and config["max_positions"] == execution.get("max_positions"),
                "HISTORICAL_REPLAY_SOURCE_MISMATCH")

    def history(self, run_id):
        with self.transaction() as db:
            run = self.read_record(db, "run", run_id)
            config = self.read_record(db, "config", run["config_id"])
            require(document(config)[1] == run["config_sha256"], "HISTORICAL_BINDING_MISMATCH")
            revisions = self.read_owner(db, "publication", run_id)
            original = next((item for item in revisions if item["supersedes"] is None), None)
            if original is None:
                return {"run": run, "config": config, "status": "awaiting_report", "last_verified_at": None}
            original_data = self.read_record(db, "report", original["report_id"])
            corrections = sorted((item for item in revisions if item["supersedes"] is not None),
                                 key=lambda item: self.read_record(db, "report", item["report_id"])["report"]["event_upper_seq"])
            head = corrections[-1] if corrections else original
            return {"run": run, "config": config, "status": "published",
                    "performance": original_data["report"], "original_ledger": original_data["source_ledger"],
                    "normalized_ledger": original_data["ledger_snapshot"],
                    "benchmark_inputs": original_data["benchmark_inputs"], "original_publication": original,
                    "last_verified_at": head["last_verified_at"], "latest_report_id": head["report_id"],
                    "corrections": [{**item, **self.read_record(db, "report", item["report_id"])} for item in corrections]}

    def feedback(self, run_id, decision_at):
        decision = instant(decision_at)
        with self.transaction() as db:
            run = self.read_record(db, "run", run_id)
            revisions = [item for item in self.read_owner(db, "publication", run_id)
                         if instant(item["feedback_available_at"]) <= decision]
            if not revisions:
                return None
            included = {item["supersedes"] for item in revisions}
            latest, = (item for item in revisions if item["report_id"] not in included)
            report = self.read_record(db, "report", latest["report_id"])["report"]
            result = {"run_id": run_id, "report_id": latest["report_id"], "scope": report["scope"],
                      "available_at": latest["feedback_available_at"], "availability_clock": latest["availability_clock"],
                      "valuation_as_of": report["valuation_as_of"],
                      "evidence_type": "historical_replay_performance" if run.get("run_kind") == "historical_replay"
                      else "realized_ledger_performance", "hypothesis_assessment": "not_evaluated",
                      "net_return_pct": report["net_return_pct"], "max_drawdown_pct": report["max_drawdown_pct"]}
            return {"feedback_id": document(result)[1], **result}
