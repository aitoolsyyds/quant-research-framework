"""Exercise retry gates with the actual first receipt and a local-only transport."""

from datetime import timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent))
import retry as r


def rejects(call, message):
    try:
        call()
    except (ValueError, FileExistsError) as error:
        assert message in str(error), (message, error)
    else:
        raise ValueError("UNEXPECTED_TEST_ACCEPTANCE:" + message)
    return message


def publish_binding(folder):
    attempt, follow, proposals, target = (folder / name for name in ("attempt-002", "prepare-002", "proposals", "module-target"))
    control = r.bind_preview(attempt, follow, proposals)
    assert control.APPROVAL == follow / "CONTROLLER_PUBLISH_APPROVAL.json"
    control.SOURCE = target
    return control


def private_publication(folder, prepared):
    control = publish_binding(folder)
    target = control.SOURCE
    target.mkdir()
    for key in ("module", "authority"):
        source = Path(prepared["original"][key]["path"])
        (target / source.name).write_bytes(source.read_bytes())
    prior = r.native.reference(target / control.MODULE.name)
    before = control.validate_actual_follow(r.native.utc().isoformat())
    correct = {"schema": "05.current_close.catalog_publish_authorization.v1", "decision": "APPROVE_05_CATALOG_ONLY",
               "publish_bindings": before["publish_bindings"], "registration_authorized_by_this_record": False,
               "service_restart_authorized_by_this_record": False, "controller_chat_id": r.CONTROLLER,
               "controller_native_evidence_ref": "LOCAL_CONTROL_ONLY_NEVER_USABLE_ON_REAL_SELECTED_PATH",
               "approved_at": r.native.utc().isoformat()}
    bad = rejects(lambda: control.confirmation(before, control.APPROVAL, "0" * 64, r.CONTROLLER, r.native.utc()),
                  "PUBLISH_CONTROLLER_APPROVAL_FILE_REQUIRED")
    r.native.document(control.APPROVAL, correct)
    digest = r.native.reference(control.APPROVAL)["sha256"]
    wrong = rejects(lambda: control.confirmation(before, control.APPROVAL, "0" * 64, r.CONTROLLER, r.native.utc()),
                    "PUBLISH_CONTROLLER_APPROVAL_SHA_MISMATCH")
    wrong_controller = rejects(lambda: control.confirmation(before, control.APPROVAL, digest, "0" * 36, r.native.utc()),
                               "PUBLISH_WRONG_CONTROLLER_OR_APPROVAL_SCOPE")
    assert prior == r.native.reference(target / control.MODULE.name)
    base = [sys.executable, "-I", "-B", __file__, str(folder), digest]
    broken = subprocess.run([*base, "crash"], check=False, capture_output=True, text=True, timeout=60)
    assert broken.returncode == -signal.SIGKILL, broken
    audit = folder / "publish-audit"
    switched = r.native.reference(target / control.MODULE.name)
    assert switched["sha256"] != prior["sha256"] and (audit / "PRE_SWITCH.json").is_file() and not (audit / "RESULT.json").exists()
    retried = subprocess.run([*base, "recover"], check=False, capture_output=True, text=True, timeout=60)
    assert retried.returncode == 0, retried
    result = json.loads(retried.stdout)
    assert result["status"] == "CATALOG_MODULE_ONLY_PUBLISHED_AND_NATIVE_READ_BACK" and result["post_switch_recovered"] is True
    assert result["registered"] is result["restarted"] is result["module_switch_repeated"] is False
    assert result["module"] == switched == r.native.reference(target / control.MODULE.name)
    replay = subprocess.run([*base, "recover"], check=False, capture_output=True, text=True, timeout=60)
    assert replay.returncode == 0 and replay.stdout == retried.stdout
    return {"missing_approval": bad, "mismatched_approval_sha": wrong, "wrong_controller": wrong_controller,
            "interrupted_child_exit": broken.returncode, "same_audit_recovery_exit": retried.returncode,
            "idempotent_recovery_exit": replay.returncode, "idempotent_recovery_same_response": True,
            "second_attempt_approval_path": str(control.APPROVAL), "private_before_sha": prior["sha256"],
            "private_after_sha": switched["sha256"], "directory_and_module_read_back": result["module"] == switched,
            "published_only_into_temp_fixture": True, "registered": False, "restarted": False}


def private_publish_process(folder, digest, operation):
    control = publish_binding(folder)
    if operation == "crash":
        control.complete_readback = lambda *args, **kwargs: os.kill(os.getpid(), signal.SIGKILL)
    return control.run(SimpleNamespace(operation="publish", wait=False, controller_chat=r.CONTROLLER,
                                       approval_sha256=digest, audit=folder / "publish-audit"))


def transport_boundaries(status, begin, deadline):
    times = []

    def send():
        times.append(True)

    with patch.object(r.native, "utc", return_value=begin) as actual:
        transport = r.bounded_transport(SimpleNamespace(request=send), status)
        transport.request()
        assert actual.call_count == 1
        duplicate = rejects(transport.request, "SECOND_HTTP_REQUEST_FORBIDDEN")
        assert actual.call_count == 2 and len(times) == 1
    with patch.object(r.native, "utc", return_value=deadline) as at_end:
        expired = rejects(r.bounded_transport(SimpleNamespace(request=send), status).request, "RETRY_WINDOW_EXPIRED")
        assert at_end.call_count == 1 and len(times) == 1
    with patch.object(r.native, "utc", return_value=deadline - timedelta(microseconds=1)) as just_before:
        r.bounded_transport(SimpleNamespace(request=send), status).request()
        assert just_before.call_count == 1 and len(times) == 2
    return {"exact_begin_sent": True, "exact_end_refusal": expired, "one_microsecond_before_end_sent": True,
            "one_time_observation_per_send": True, "second_request_refusal": duplicate}


def private_paths(folder, sealed_status, digest):
    attempt = folder / "attempt-002"
    follow = folder / "prepare-002"
    proposals = folder / "proposals"
    now = r.native.utc()
    schedule = sealed_status | {"not_before": (now - timedelta(seconds=4)).isoformat()}
    credential = folder / "control_only"
    credential.write_text("local-only-stub")
    credential.chmod(0o600)
    response = ("ticker,date,close,closeunadj,volume,lastupdated\n"
                "MSFT,2026-12-08,100.00,100.00,1,2026-12-08\n"
                "WMT,2026-12-08,50.00,50.00,1,2026-12-08\n").encode()
    requests = []
    original_os = r.native.os

    class PrivateOS:
        def __getattr__(self, name):
            return getattr(original_os, name)

        def open(self, path, *args, **kwargs):
            if Path(path).name == "sharadar.key":
                return original_os.open(credential, *args, **kwargs)
            assert Path(path).is_relative_to(folder)
            return original_os.open(path, *args, **kwargs)

    class Response:
        status = 200

        def read(self, limit):
            assert limit > len(response)
            return response

        def getheader(self, name):
            return {"Content-Type": "text/csv", "Date": None}[name]

    class LocalTransport:
        def __init__(self, host, timeout):
            assert host == "api.sharadar.com" and timeout == 25

        def request(self, method, path, headers):
            url = urlsplit(path)
            params = parse_qs(url.query)
            assert params.pop("api_key") == ["local-only-stub"]
            assert method == "GET" and url.path == "/v1.0/data/stocks" and headers == {"Accept": "text/csv"}
            assert params == {"ticker": ["MSFT,WMT"], "from": ["2026-12-08"], "to": ["2026-12-08"],
                              "fields": ["ticker,date,close,closeunadj,volume,lastupdated"], "limit": ["2"],
                              "format": ["csv"], "sort": ["date.asc"]}
            requests.append(params)

        def getresponse(self):
            return Response()

        def close(self):
            pass

    with patch.object(r, "schedule", return_value=schedule), patch.object(r.native, "os", PrivateOS()), \
         patch.object(r.native, "HTTPSConnection", LocalTransport):
        assert r.watch(attempt, digest) == 0
        duplicate = rejects(lambda: r.watch(attempt, digest), "File exists")
        assert len(requests) == 1
        started = r.own_start(attempt, digest)
        r.verify_claim(attempt, started)
    follower = r.bind_follower(attempt)
    receipt, raw, grant = (attempt / name for name in ("RECEIPT.json", "licensed_prices_private.csv", "PROPOSED_GRANT.json"))
    batch = follower.complete(receipt, raw, grant, started)
    follow.mkdir()
    proposal_ref = r.prepare(attempt, proposals, grant, batch, r.native.utc().isoformat())
    proposal = r.read(Path(proposal_ref["path"]))
    scoped = {(row["symbol"], row["security_id"], row["session_date"]) for row in proposal["proposed_proof"]["rows"]}
    assert scoped == {("MSFT", "SHARADAR:198508", r.native.SESSION), ("WMT", "SHARADAR:199233", r.native.SESSION)}
    r.native.document(follow / "RESULT.json", {"status": "ACTUAL_LICENSED_CAPTURE_AND_ORIGINAL_05_PROPOSAL_VERIFIED",
                      "at_utc": r.native.utc().isoformat(), "batch_id": batch, "original_proposal_result": proposal_ref, "registered": False})
    preview = r.bind_preview(attempt, follow, proposals)
    verified = preview.validate_actual_follow(r.native.utc().isoformat())
    assert verified["status"] == "PREVIEW_READY_CONTROLLER_CONFIRMATION_REQUIRED"
    assert verified["publish_bindings"]["actual_capture_payload_sha256"] == sha256(response).hexdigest()
    legacy_follow = r.bind_preview(attempt, r.ORIGINAL / "prepare-001", proposals)
    bad_old_follower = rejects(lambda: legacy_follow.validate_actual_follow(r.native.utc().isoformat()),
                               "PUBLISH_ORIGINAL_FOLLOW_RESULT_NOT_VERIFIED")
    raw.write_bytes(response + b" ")
    bad_payload = rejects(lambda: preview.validate_actual_follow(r.native.utc().isoformat()),
                          "PUBLISH_ORIGINAL_CAPTURE_PIN_OR_SCOPE_MISMATCH")
    raw.write_bytes(response)
    published = private_publication(folder, proposal)
    assert proposal["publication"] is proposal["formal_database_write"] is False
    return {"private_fake_transport_calls": len(requests), "contract": requests[0], "retained_scope": sorted(scoped),
            "native_prepare": proposal["status"], "native_preview": verified["status"],
            "duplicate_watch_refusal": duplicate, "old_follower_refusal": bad_old_follower,
            "mutated_payload_refusal": bad_payload, "publication": published}


def main():
    digest = r.native.reference(r.FIRST)["sha256"]
    first = r.schedule(digest)
    start = r.native.close05.instant(first["not_before"])
    deadline = r.native.close05.instant(first["deadline"])
    transport = transport_boundaries(first, start, deadline)
    wrong = rejects(lambda: r.schedule("0" * 64), "ORIGINAL_FIRST_ATTEMPT_BYTES_DRIFT")
    too_late = rejects(lambda: r.window(first, deadline), "RETRY_WINDOW_EXPIRED")
    with TemporaryDirectory(prefix="private-retry-", dir=r.HERE) as folder:
        private = Path(folder)
        too_early = rejects(lambda: r.claim_request(private, first, start - timedelta(microseconds=1)), "RETRY_WINDOW_NOT_OPEN")
        assert not (private / "REQUEST_CLAIM.json").exists()
        r.claim_request(private, first, start)
        wrong_attempt = subprocess.run([sys.executable, "-I", "-B", str(r.HERE / "retry.py"), "status", "--attempt",
                                        str(r.ORIGINAL / "attempt-001"), "--first-result-sha256", digest],
                                       check=False, capture_output=True, text=True, timeout=20)
        assert wrong_attempt.returncode == 2 and json.loads(wrong_attempt.stdout)["reason"] == "EXACT_ATTEMPT_002_REQUIRED"
        test = private_paths(private, first, digest)
    assert not r.ATTEMPT.exists() and not r.FOLLOW.exists() and not r.PROPOSALS.exists()
    print(json.dumps({"status": "PRIVATE_RETRY_TESTS_PASSED", "first_actual_empty": first["first_actual_empty"],
                      "exact_window": [start.isoformat(), deadline.isoformat()], "non_native_window_tests": [wrong, too_early, too_late],
                      "wrong_attempt": json.loads(wrong_attempt.stdout), "private": test, "transport_boundary": transport,
                      "real_network_requests": 0, "production_publication": False, "production_registration": False},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    if len(sys.argv) == 4:
        raise SystemExit(private_publish_process(Path(sys.argv[1]), *sys.argv[2:]))
    main()
