"""Fixture-only receipt intake, Wave7 posting, and read-only native 04 reporting."""
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
CATALOG = HERE / "fixture_catalog.json"
CATALOG_SHA = "46247b68e493ad9f359a94490d2cb776807fd5d85d2f716b93517d1f3cb4fa53"
MODE = "approved_physical_receipt_candidate_isolated"
SCOPE = "isolated_physical_receipt_fixture_only"
MARKET_TZ = ZoneInfo("America/New_York")
POSITION = "carrying_position"
OPEN_MARK = "opening_option_mark"
SHARE_MARK = "settled_share_mark"
EXERCISE = "exercise_confirmed"
NO_EXERCISE = "do_not_exercise"
FUNDING = "funding_confirmed"
DELIVERY = "deliver_shares"
PROOF_KINDS = {EXERCISE, NO_EXERCISE, FUNDING, DELIVERY}
RECEIPTS = """
CREATE TABLE IF NOT EXISTS physical_receipts (
    receipt_id TEXT PRIMARY KEY, case_id TEXT NOT NULL, raw TEXT NOT NULL,
    raw_sha256 TEXT NOT NULL UNIQUE, source_id TEXT NOT NULL UNIQUE, received_at TEXT NOT NULL,
    intake_sha256 TEXT NOT NULL UNIQUE
);
"""
COMMON = {"receipt_id", "case_id", "kind", "source_class", "source_id", "account_id", "currency",
          "series", "position_side", "contracts", "position_ref", "occurred_at", "source_available_at"}
FIELDS = {
    POSITION: {"cash_cents", "underlier_id", "strike_cents", "standard_shares", "expiry_date", "value_date"},
    OPEN_MARK: {"mark_total_cents", "marked_instrument"},
    SHARE_MARK: {"mark_unit_cents", "marked_instrument"},
    EXERCISE: {"outcome", "effective_date"},
    NO_EXERCISE: {"outcome", "effective_date", "delivery_neutral"},
    FUNDING: {"exercise_ref", "available_cents", "cleared_cash_credit_cents", "funding_status"},
    DELIVERY: {"exercise_ref", "funding_ref", "security_id", "shares", "strike_cash_debit_cents",
               "value_date", "share_direction", "cash_direction", "settlement_status", "fees_cents",
               "share_posting_ref", "cash_posting_ref"},
}


def require(condition, code):
    if not condition:
        raise ValueError(code)


def unique(items):
    result = dict(items)
    require(len(result) == len(items), "DUPLICATE_RECEIPT_FIELD")
    return result


def digest(data):
    return sha256(data).hexdigest()


def json_data(raw):
    body = json.loads(raw, object_pairs_hook=unique)
    require(isinstance(body, dict), "RECEIPT_OBJECT_REQUIRED")
    return body


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def identified(value):
    return type(value) is str and bool(value.strip()) and value == value.strip()


def cents(value):
    return type(value) is int and value >= 0


def dollars(value):
    return f"{value // 100}.{value % 100:02}"


class ReceiptBook:
    def __init__(self, path, engine, performance, clock=now):
        self.path = path.resolve()
        require(self.path.is_relative_to(HERE) and self.path.parent.name.startswith("private-"),
                "PRIVATE_RECEIPT_BOOK_REQUIRED")
        self.engine, self.performance, self.clock = engine, performance, clock
        raw = CATALOG.read_bytes()
        require(digest(raw) == CATALOG_SHA, "FIXTURE_CATALOG_CHANGED")
        self.catalog = json_data(raw)
        require(self.catalog["scope"] == SCOPE and self.catalog["live_order_authority"] is False,
                "FIXTURE_AUTHORITY_ONLY")

    @contextmanager
    def transaction(self, readonly=False):
        with closing(self.engine.connect(self.path, readonly)) as db, db:
            if not readonly:
                db.executescript(self.engine.SCHEMA + RECEIPTS)
            db.execute("BEGIN" if readonly else "BEGIN IMMEDIATE")
            yield db

    def authorized(self, case_id, cut):
        case = self.catalog["cases"].get(case_id)
        require(case is not None, "ACCOUNT_CASE_NOT_APPROVED")
        at = self.engine.instant(cut)
        require(self.engine.instant(case["approved_at"]) <= at < self.engine.instant(case["expires_at"]),
                "CASE_AUTHORITY_NOT_EFFECTIVE")
        return case

    def validate(self, raw, cut):
        row = json_data(raw)
        case_id = row.get("case_id")
        case = self.authorized(case_id, cut)
        receipt_id, kind = row.get("receipt_id"), row.get("kind")
        require(identified(receipt_id) and case["receipts"].get(receipt_id) == digest(raw),
                "RECEIPT_NOT_IN_APPROVED_CATALOG")
        require(row.get("source_class") == ("market_mark_fixture" if kind in {OPEN_MARK, SHARE_MARK}
                                           else "account_primary_fixture")
                and identified(row.get("source_id")), "CUSTOMER_ACCOUNT_PRIMARY_RECEIPT_REQUIRED")
        require(kind in FIELDS and set(row) == COMMON | FIELDS[kind], "INCOMPLETE_OR_EXTRA_RECEIPT_FIELDS")
        require((row["account_id"], row["series"], row["position_ref"], row["currency"]) ==
                (case["account_id"], case["series"], case["position_ref"], "USD")
                and row["position_side"] == "long" and type(row["contracts"]) is int and row["contracts"] == 1,
                "RECEIPT_ACCOUNT_SERIES_POSITION_MISMATCH")
        occurred, available, received = map(self.engine.instant, (row["occurred_at"], row["source_available_at"], cut))
        require(occurred <= available <= received, "RECEIPT_NOT_YET_SOURCE_AVAILABLE")
        self.validate_terms(row, case, occurred)
        return row

    def validate_terms(self, row, case, occurred):
        kind = row["kind"]
        if kind == POSITION:
            require(cents(row["cash_cents"]) and row["cash_cents"] > 0
                    and type(row["standard_shares"]) is int and row["standard_shares"] == 100
                    and type(row["strike_cents"]) is int and row["strike_cents"] == case["strike_cents"]
                    and (row["underlier_id"], row["expiry_date"], row["value_date"]) ==
                    (case["underlier_id"], case["expiry_date"], case["value_date"])
                    and row["receipt_id"] == case["position_ref"], "APPROVED_POSITION_TERMS_MISMATCH")
        elif kind in {OPEN_MARK, SHARE_MARK}:
            amount = row["mark_total_cents"] if kind == OPEN_MARK else row["mark_unit_cents"]
            instrument = case["series"] if kind == OPEN_MARK else case["underlier_id"]
            require(cents(amount) and amount > 0 and row["marked_instrument"] == instrument,
                    "AUTHORIZED_MARK_MISMATCH")
        elif kind in {EXERCISE, NO_EXERCISE}:
            expected = "exercised" if kind == EXERCISE else "not_exercised"
            require(row["outcome"] == expected and row["effective_date"] == case["expiry_date"] == occurred.astimezone(MARKET_TZ).date().isoformat()
                    and (kind != NO_EXERCISE or row["delivery_neutral"] is True), "FINAL_OUTCOME_MISMATCH")
        elif kind == FUNDING:
            require(row["funding_status"] == "settled_available" and cents(row["available_cents"])
                    and row["available_cents"] >= case["strike_cents"] * 100
                    and type(row["cleared_cash_credit_cents"]) is int and row["cleared_cash_credit_cents"] == 0,
                    "FUNDED_EXISTING_CASH_REQUIRED")
        else:
            require(row["share_direction"] == "credit" and row["cash_direction"] == "debit",
                    "PHYSICAL_DELIVERY_DIRECTION_MISMATCH")
            require(row["settlement_status"] == "settled"
                    and identified(row["share_posting_ref"]) and identified(row["cash_posting_ref"])
                    and row["share_posting_ref"] != row["cash_posting_ref"], "BOTH_SETTLED_DELIVERY_LEGS_REQUIRED")
            require(type(row["shares"]) is int and row["shares"] == 100
                    and row["security_id"] == case["underlier_id"]
                    and type(row["strike_cash_debit_cents"]) is int
                    and row["strike_cash_debit_cents"] == case["strike_cents"] * 100
                    and row["value_date"] == case["value_date"] == occurred.astimezone(MARKET_TZ).date().isoformat(),
                    "PHYSICAL_DELIVERY_TERMS_MISMATCH")
            require(type(row["fees_cents"]) is int and row["fees_cents"] == 0, "NONZERO_FEE_OUTSIDE_FIXTURE_SCOPE")

    def intake(self, raw):
        received_at = self.clock()
        row = self.validate(raw, received_at)
        receipt_id, case_id, raw_hash = row["receipt_id"], row["case_id"], digest(raw)
        with self.transaction() as db:
            old = db.execute("SELECT raw_sha256,received_at,intake_sha256 FROM physical_receipts WHERE receipt_id=?",
                             (receipt_id,)).fetchone()
            if old:
                require(old["raw_sha256"] == raw_hash, "DUPLICATE_RECEIPT_CONFLICT")
                self.receipt(db, case_id, receipt_id, received_at)
                return {"status": "REPLAYED", "received_at": old["received_at"], "intake_sha256": old["intake_sha256"]}
            token = self.engine.hash_body([case_id, receipt_id, raw_hash, received_at, CATALOG_SHA])
            require(db.execute("SELECT 1 FROM physical_receipts WHERE source_id=?", (row["source_id"],)).fetchone()
                    is None, "DUPLICATE_SOURCE_RECEIPT")
            db.execute("INSERT INTO physical_receipts VALUES (?,?,?,?,?,?,?)",
                       (receipt_id, case_id, raw.decode(), raw_hash, row["source_id"], received_at, token))
            return {"status": "RECEIVED", "received_at": received_at, "intake_sha256": token}

    def receipt(self, db, case_id, receipt_id, cut):
        saved = db.execute("SELECT * FROM physical_receipts WHERE receipt_id=? AND case_id=?",
                           (receipt_id, case_id)).fetchone()
        require(saved is not None, "ORIGINAL_PROJECT_INTAKE_MISSING")
        require(self.engine.instant(saved["received_at"]) <= self.engine.instant(cut), "RECEIPT_AFTER_CUTOFF")
        raw = saved["raw"].encode()
        require(saved["raw_sha256"] == digest(raw)
                and saved["intake_sha256"] == self.engine.hash_body(
                    [case_id, receipt_id, digest(raw), saved["received_at"], CATALOG_SHA]),
                "RECEIPT_INTAKE_CHANGED")
        row = self.validate(raw, saved["received_at"])
        require(row["source_id"] == saved["source_id"], "RECEIPT_INTAKE_CHANGED")
        return {**row, "available_at": row["source_available_at"], "received_at": saved["received_at"],
                "intake_sha256": saved["intake_sha256"]}

    def initialize(self, case_id):
        at = self.clock()
        case = self.authorized(case_id, at)
        with self.transaction() as db:
            require(self.engine.instant(at) >= self.engine.instant(case["expiry_close_at"]),
                    "PHYSICAL_EXPIRY_NOT_REACHED")
            position = self.receipt(db, case_id, case["position_ref"], at)
            require(position["kind"] == POSITION, "APPROVED_CARRYING_POSITION_REQUIRED")
            config = {
                "case": case_id, "case_ref": self.engine.hash_body([case_id, CATALOG_SHA]),
                "mode": MODE, "approval_fixture_sha256": CATALOG_SHA,
                "account_id": case["account_id"], "source_expiry_ledger_id": case["isolated_expiry_ledger_id"],
                "starting_cash_cents": position["cash_cents"], "position_intake_sha256": position["intake_sha256"],
                "currency": "USD", "reference_only_intrinsic_cents": 0,
                "call_strike_total_cents": position["strike_cents"] * position["standard_shares"],
                "public_terms": {"series": case["series"], "underlier_id": position["underlier_id"],
                                 "standard_shares_per_contract": position["standard_shares"],
                                 "simulated_value_date_if_expiry_exercise": position["value_date"]},
            }
            old = db.execute("SELECT config FROM physical_cases WHERE id=?", (case_id,)).fetchone()
            if old:
                require(old["config"] == self.engine.encoded(config), "CASE_CONTENT_CONFLICT")
                return self.engine.history(db, case_id)["events"][0]
            db.execute("INSERT INTO physical_cases VALUES (?,?)", (case_id, self.engine.encoded(config)))
            return self.engine.event(db, config, None, {"event_id": "init", "kind": "bind_expiry", "at": at},
                                     self.engine.opening(config), {"account_position_intake": position["intake_sha256"],
                                                                   "mode": MODE})["event"]

    def post(self, case_id, receipt_id, request_id, cutoff):
        at = self.clock()
        require(self.engine.instant(cutoff) <= self.engine.instant(at), "FUTURE_DECISION_CUTOFF")
        self.authorized(case_id, at)
        with self.transaction() as db:
            proof = self.receipt(db, case_id, receipt_id, cutoff)
            kind = proof["kind"]
            require(kind in PROOF_KINDS, "RECEIPT_KIND_CANNOT_MOVE_ACCOUNT")
            old = db.execute("""SELECT request FROM physical_events WHERE case_id=? AND request_id=?
                                UNION ALL SELECT request FROM physical_replay_aliases WHERE case_id=? AND request_id=?""",
                             (case_id, request_id, case_id, request_id)).fetchone()
            posted = db.execute("SELECT body FROM physical_events WHERE case_id=? AND proof_id=?",
                                (case_id, receipt_id)).fetchone()
            if posted:
                require(self.engine.instant(json.loads(posted["body"])["at"]) <= self.engine.instant(cutoff),
                        "PRIOR_POST_AFTER_CUTOFF")
            request = {"event_id": request_id, "kind": kind, "proof_id": receipt_id,
                       "at": json.loads(old["request"])["at"] if old else at}

            def checked(config, _kind, _request):
                require(config["mode"] == MODE and config["approval_fixture_sha256"] == CATALOG_SHA,
                        "LEGACY_OR_UNAPPROVED_CASE_REJECTED")
                history = self.engine.history(db, case_id)
                state = history["latest"]["state"]
                if kind == FUNDING:
                    require(proof["exercise_ref"] == state["outcome_ref"] and state["outcome_ref"] is not None
                            and proof["available_cents"] == state["cash_cents"], "FUNDING_POSITION_MISMATCH")
                if kind in {FUNDING, DELIVERY}:
                    predecessor = history["latest"]["kind"]
                    refs = {"exercise_confirmed": state["outcome_ref"], "funding_confirmed": state["funding_ref"]}
                    if predecessor in refs:
                        prior = self.receipt(db, case_id, refs[predecessor], cutoff)
                        require(self.engine.instant(prior["occurred_at"]) <= self.engine.instant(proof["occurred_at"]),
                                "ACCOUNT_EVENT_TIME_REGRESSION")
                return proof

            return self.engine.advance(db, case_id, request, checked)

    def report(self, case_id, cutoff):
        require(self.engine.instant(cutoff) <= self.engine.instant(self.clock()), "FUTURE_DECISION_CUTOFF")
        case = self.authorized(case_id, cutoff)
        with self.transaction(readonly=True) as db:
            history = self.engine.history(db, case_id)
            last = next((row for row in reversed(history["events"])
                         if self.engine.instant(row["at"]) <= self.engine.instant(cutoff)), None)
            require(last is not None and last["state"]["status"] in
                    {"RECEIPT_CONFIRMED_NOT_EXERCISED", "RECEIPT_PHYSICAL_DELIVERY_POSTED"},
                    "PHYSICAL_EXPIRY_UNRESOLVED_AS_OF")
            config, state = history["config"], last["state"]
            require(config["mode"] == MODE and config["approval_fixture_sha256"] == CATALOG_SHA,
                    "LEGACY_OR_UNAPPROVED_CASE_REJECTED")
            begin = self.receipt(db, case_id, case["opening_mark_ref"], cutoff)
            position = self.receipt(db, case_id, case["position_ref"], cutoff)
            require(begin["kind"] == OPEN_MARK and position["kind"] == POSITION
                    and self.engine.instant(position["occurred_at"]) <= self.engine.instant(begin["occurred_at"])
                    < self.engine.instant(last["at"]), "OPENING_OPTION_VALUATION_MISMATCH")
            proofs = {}
            for event in history["events"]:
                if event["seq"] > last["seq"] or event["kind"] not in PROOF_KINDS:
                    continue
                detail = event["detail"]
                receipt = self.receipt(db, case_id, detail["evidence_id"], event["at"])
                require(detail["proof_sha256"] == self.engine.hash_body(receipt),
                        "POSTED_EVIDENCE_BINDING_CHANGED")
                proofs[receipt["receipt_id"]] = receipt
            outcome = proofs[state["outcome_ref"]]
            end_at = last["at"]
            end_positions = []
            if state["shares"]:
                delivered = proofs[state["delivery_ref"]]
                share_mark = self.receipt(db, case_id, case["share_mark_ref"], cutoff)
                require(share_mark["kind"] == SHARE_MARK and self.engine.instant(delivered["occurred_at"])
                        <= self.engine.instant(share_mark["occurred_at"]), "SHARE_VALUATION_BEFORE_DELIVERY")
                end_positions = [self.marked(share_mark, case["underlier_id"], state["shares"], "mark_unit_cents")]
                end_at = max(end_at, share_mark["occurred_at"], key=self.engine.instant)
            valuated = self.performance
            inputs = [{
                "as_of": begin["occurred_at"], "available_at": max(position["received_at"], begin["received_at"],
                                                                 key=self.engine.instant),
                "event_upper_seq": 0, "cash": dollars(position["cash_cents"]), "fees_to_date": "0.00",
                "positions": [self.marked(begin, case["series"], 1, "mark_total_cents")],
            }, {"as_of": end_at, "available_at": end_at, "event_upper_seq": last["seq"],
                "cash": dollars(state["cash_cents"]), "positions": end_positions, "fees_to_date": "0.00"}]
            report_input = {"schema": valuated.SCHEMA, "publisher": "03", "return_basis": valuated.BASIS,
                            "currency": "USD", "account_id": case["account_id"], "scope": SCOPE,
                            "valuation_basis": "receipt_matched_contract_to_settled_share_or_cash",
                            "cash_flow_policy": "no_external_cash_flows", "cost_policy": "fixture_zero_fees_only",
                            "execution_assumptions": {"fixture_only": True, "live_order_authority": False,
                                                      "approved_fixture_sha256": CATALOG_SHA,
                                                      "outcome_intake_sha256": outcome["intake_sha256"]},
                            "source_ledger_id": last["ledger_id"],
                            "source_ledger_sha256": valuated.document(
                                [row for row in history["events"] if row["seq"] <= last["seq"]])[1],
                            "valuations": inputs}
            report = valuated.build_report(report_input)
            require(self.engine.instant(report["first_input_complete_at"]) <= self.engine.instant(cutoff),
                    "REPORT_INPUT_AFTER_CUTOFF")
            return report

    @staticmethod
    def marked(mark, instrument, quantity, value_field):
        return {"instrument_id": instrument, "quantity": str(quantity),
                "mark": {"ref": mark["intake_sha256"], "as_of": mark["occurred_at"],
                         "available_at": mark["received_at"], "price": dollars(mark[value_field])}}
