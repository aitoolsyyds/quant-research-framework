"""Use an in-memory transport and prove the original dated receipt/claim contract."""

import argparse
from datetime import date, timedelta
from http.client import HTTPException
import json
from pathlib import Path
import re
import subprocess
import sys
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit


sys.path.insert(0, str(Path(__file__).resolve().parent))
import collect_close as entry


HERE, NATIVE = entry.HERE, entry.NATIVE
CONTROL = entry.CLOSE.CONTROL
DAY = date.fromisoformat("2026-12-08")
RETRY = entry.intake.PORTAL / "dec08_licensed_close_retry_candidate"
FIRST_HASH = "0adfe74730b2aa13793e44a4c9850010fd53a4945a7221ea7e352d94f53fe462"


class Clock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value


class Response:
    status = 200

    def __init__(self, body, clock, delivered):
        self.body, self.clock, self.delivered = body, clock, delivered

    def read(self, limit):
        assert limit == NATIVE.CAPTURE_LIMIT + 1
        self.clock.value = self.delivered
        return self.body

    def getheader(self, name):
        return {"Date": None, "Content-Type": "text/csv; charset=utf-8"}[name]


class Transport:
    def __init__(self, day, clock, delivered, case, scope_file):
        self.day, self.clock, self.delivered, self.case = day, clock, delivered, case
        self.scope_file = scope_file
        self.calls = 0
        self.closed = False

    def connect(self, host, *, timeout):
        assert host == NATIVE.HOST and timeout == 25
        if self.case == "expired-at-send":
            self.clock.value = self.delivered
        if self.case == "scope-drift-at-send":
            with self.scope_file.open("ab") as path:
                path.write(b"\n")
        self.connection = SimpleNamespace(request=self.request, getresponse=self.response, close=self.close)
        return self.connection

    def request(self, method, target, *, headers):
        self.calls += 1
        assert method == "GET" and headers == {"Accept": "text/csv"}
        url = urlsplit(target)
        query = parse_qs(url.query)
        assert url.path == NATIVE.ENDPOINT
        assert query == {"ticker": ["MSFT,WMT"], "from": [str(self.day)], "to": [str(self.day)], "limit": ["2"],
                         "fields": [",".join(entry.CLOSE.FIELDS)], "format": ["csv"], "sort": ["date.asc"],
                         "api_key": ["ISOLATED_CONTROL_WITHOUT_ACCESS"]}
        if self.case == "transport-error":
            raise HTTPException("UPPERCASE_PRIVATE_MARKER_MUST_NOT_BE_LOGGED")
        if self.case == "transport-value-error":
            raise ValueError("UPPERCASE_PRIVATE_MARKER_MUST_NOT_BE_LOGGED")
        if self.case == "second-send":
            self.connection.request(method, target, headers=headers)

    def response(self):
        header = "ticker,date,close,closeunadj,volume,lastupdated\n"
        text = header
        if self.case != "empty":
            used = self.day - timedelta(days=1) if self.case == "wrong-rows" else self.day
            text += f"MSFT,{used},13,13,20,{used}\nWMT,{used},17,17,30,{used}\n"
        content = b"x" * (NATIVE.CAPTURE_LIMIT + 1) if self.case == "oversize" else text.encode()
        return Response(content, self.clock, self.delivered)

    def close(self):
        self.closed = True


def original_status(path, args):
    completed = subprocess.run([sys.executable, "-I", "-B", str(path), "status", *args],
                               check=False, capture_output=True, text=True, timeout=25)
    assert completed.returncode == 0 and not completed.stderr
    return json.loads(completed.stdout)


def fixture(folder, session, case):
    folder.mkdir(mode=0o700)
    attempt = folder / "attempt"
    scope_file = folder / "CONTROL_SCOPE.json"
    plan = entry.intake.preflight.plan(session)
    close = entry.stamp(plan["official_close_utc"])
    start = close + timedelta(minutes=30)
    deadline = close + timedelta(hours=2)
    declared_day = "2026-12-09" if case == "wrong-session" else str(session)
    scope = {"status": "PENDING" if case == "pending" else CONTROL, "controller_chat": CONTROL,
             "controller_native_evidence_ref": "isolated fixture, no actual authorization",
             "at": (close - timedelta(hours=1)).isoformat(), "date": declared_day, "symbols": ["MSFT", "WMT"],
             "declared_use": "licensed_existing_valuation_only", "approved_request_count": 1,
             "additional_fee_authorized": case == "extra-fee", "production_registration_authorized_by_this_wrapper": False,
             "schedule": {"attempt": str(attempt), "session": declared_day, "official_close_at": close.isoformat(),
                          "calendar_version": plan["calendar_version"], "not_before": start.isoformat(),
                          "deadline": deadline.isoformat(), "next_http_requests_max": 1}}
    NATIVE.document(scope_file, scope)
    when = {"before-close": close - timedelta(microseconds=1), "before-window": start - timedelta(microseconds=1),
            "past-window": deadline}.get(case, start)
    clock = Clock(when)
    delivered = deadline if case in {"late", "expired-at-send"} else start + timedelta(seconds=1)
    transport = Transport(session, clock, delivered, case, scope_file)
    scope_sha = "0" * 64 if case == "wrong-scope-hash" else NATIVE.reference(scope_file)["sha256"]
    return attempt, (session, scope_file, scope_sha, CONTROL), SimpleNamespace(clock=clock, connection=transport.connect), transport


def execute(folder, session, case):
    attempt, source, emulator, transport = fixture(folder, session, case)
    try:
        code, result = entry.collect(*source, emulator=emulator)
    except ValueError as error:
        code, result = (75 if str(error) in entry.WAIT else 2), {"reason": str(error)}
    return attempt, source, emulator, transport, code, result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("label")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.label):
        parser.error("Use a new lowercase alphanumeric or hyphenated label")
    out = HERE / f"verification-{args.label}"
    out.mkdir(mode=0o700)
    protected = [Path(NATIVE.__file__), RETRY / "retry.py", RETRY / "attempt-002/RECEIPT.json",
                 entry.CLOSE.AUTHORITY, entry.CLOSE.HERE.parents[1] / "local/data_support/quote_batches.sqlite3"]
    before = [NATIVE.reference(path) for path in protected]
    first = original_status(Path(NATIVE.__file__), [])
    old_retry = original_status(RETRY / "retry.py", ["--first-result-sha256", FIRST_HASH])
    assert first["session"] == old_retry["session"] == str(DAY)
    assert old_retry["attempt_already_reserved"] and first["next_http_requests_max"] == old_retry["next_http_requests_max"] == 1

    positives = {}
    for session in (DAY, date.fromisoformat("2026-12-07")):
        attempt, source, emulator, transport, code, result = execute(out / str(session), session, "full")
        assert code == 0 and transport.calls == result["request_calls"] == 1 and transport.closed
        assert {path.name for path in attempt.iterdir()} == set(entry.intake.FILES)
        assert all(path.stat().st_mode & 0o777 == 0o600 for path in attempt.iterdir())
        _, files, _ = entry.intake.validate(session, attempt, source[1], source[2], result["receipt"]["sha256"], control=True)
        prior_files = {path.name: NATIVE.reference(path) for path in attempt.iterdir()}
        try:
            entry.collect(*source, emulator=emulator)
        except ValueError as error:
            assert str(error) == "COLLECTION_ATTEMPT_ALREADY_RESERVED"
        else:
            raise AssertionError("EXPECTED_SAME_ATTEMPT_REFUSAL")
        assert prior_files == {path.name: NATIVE.reference(path) for path in attempt.iterdir()} and transport.calls == 1
        positives[str(session)] = {"files": files, "repeated_request_calls": 0, "scope": CONTROL}

    rejected = {}
    for case, expected_code, reason, calls in (
        ("wrong-session", 2, "COLLECTION_EXACT_DATED_CONTROLLER_SCOPE_REQUIRED", 0),
        ("pending", 2, "COLLECTION_EXACT_DATED_CONTROLLER_SCOPE_REQUIRED", 0),
        ("extra-fee", 2, "COLLECTION_EXACT_DATED_CONTROLLER_SCOPE_REQUIRED", 0),
        ("wrong-scope-hash", 2, "COLLECTION_APPROVED_SCOPE_SHA_MISMATCH", 0),
        ("before-close", 75, "CAPTURE_SESSION_NOT_CLOSED", 0),
        ("before-window", 75, "CAPTURE_PROVIDER_WINDOW_NOT_OPEN", 0),
        ("past-window", 2, "CAPTURE_PROVIDER_WINDOW_EXPIRED", 0),
        ("expired-at-send", 2, "CAPTURE_PROVIDER_WINDOW_EXPIRED", 0),
        ("scope-drift-at-send", 2, "COLLECTION_APPROVED_SCOPE_CHANGED", 0),
        ("late", 2, "CAPTURE_PROVIDER_WINDOW_EXPIRED", 1),
        ("wrong-rows", 2, "CLOSE_BATCH_RESPONSE_COVERAGE_MISMATCH", 1),
        ("oversize", 2, "PROVIDER_HTTP_OR_PAYLOAD_LIMIT", 1),
        ("transport-error", 2, "HTTPException", 1),
        ("transport-value-error", 2, "ValueError", 1),
        ("second-send", 2, "COLLECTION_SECOND_HTTP_REQUEST_FORBIDDEN", 1),
    ):
        attempt, _, _, transport, code, result = execute(out / case, DAY, case)
        assert (code, result["reason"], transport.calls) == (expected_code, reason, calls), (case, code, result)
        assert not (attempt / "RECEIPT.json").exists()
        if (attempt / "FAILURE.json").is_file():
            assert "UPPERCASE_PRIVATE_MARKER" not in (attempt / "FAILURE.json").read_text()
        rejected[case] = {"exit": code, "reason": reason, "mock_request_calls": calls}

    attempt, _, _, transport, code, result = execute(out / "empty", DAY, "empty")
    receipt = json.loads((attempt / "RECEIPT.json").read_text())
    assert code == 75 and transport.calls == 1 and receipt["rows_received"] == 0
    assert receipt["status"] == "RECEIVED_PARTIAL_PROBE" and not (attempt / "PROPOSED_GRANT.json").exists()

    # The normal CLI receives a control scope and refuses it before it can allocate or access transport.
    attempt, source, _, _ = fixture(out / "control-against-normal", DAY, "full")
    normal = subprocess.run([sys.executable, "-I", "-B", str(Path(entry.__file__)), "collect",
                             "--session", str(DAY), "--scope", str(source[1]), "--scope-sha256", source[2],
                             "--controller", entry.intake.CONTROLLER], check=False, capture_output=True, text=True, timeout=25)
    denial = json.loads(normal.stdout)
    assert normal.returncode == 2 and not normal.stderr and not attempt.exists()
    assert denial["reason"] == "COLLECTION_EXACT_DATED_CONTROLLER_SCOPE_REQUIRED" and denial["request_calls"] == 0
    rejected["control-against-normal"] = denial

    assert before == [NATIVE.reference(path) for path in protected]
    output = out / "RESULT.json"
    NATIVE.document(output, {"status": "DATED_COLLECTION_CONTROL_REPLAY_VERIFIED", "actual_original_status": first,
                             "actual_original_retry_status": old_retry, "control_days": positives, "rejections": rejected,
                             "header_only": result, "unchanged_original": before,
                             "adapter": NATIVE.reference(Path(entry.__file__)), "network_requests": 0,
                             "credential_file_reads": 0, "production_writes": 0, "production_approval_created": False})
    print(json.dumps(NATIVE.reference(output), ensure_ascii=False))


if __name__ == "__main__":
    main()
