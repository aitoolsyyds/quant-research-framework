"""Make the local-delivery patch and an isolated, source-identical Wave 12 worker launcher."""
from difflib import unified_diff
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "wave13/local_delivery.py"
EXPECTED = "94c81ea0dcf941b44a4d50226327a87d46f86cfaa63ad85d46edae5b16d48c64"


def build():
    raw = SOURCE.read_bytes()
    assert sha256(raw).hexdigest() == EXPECTED
    before = raw.decode()
    after = before.removeprefix('"""One-shot relay and bounded loopback receiver for the accepted Wave 12 local outbox."""')
    after = '"""One-shot relay and bounded loopback receiver for verified worker outbox batches."""' + after

    def replace(old, new):
        nonlocal after
        assert after.count(old) == 1, old
        after = after.replace(old, new)

    replace('from hashlib import sha256\n', '')
    replace('from http.client import HTTPConnection', 'from http.client import HTTPConnection, HTTPException')
    replace('from local_portal import CHANNEL, Journal, checked, current_time, document',
            'from local_portal import CHANNEL, Journal, checked, current_time, document\n'
            'from worker_outbox import DeliveryError, need, read_worker, staged as stored_batch, sync, verify_staged')
    start = after.index("SOURCE = HERE")
    after = after[:start] + after[after.index("PATH =", start):]
    replace('KINDS = {"session_ready", "session_late", "weekly_ready", "weekly_late"}\n', '')
    start = after.index("class DeliveryError")
    after = after[:start] + after[after.index("def destination", start):]
    start = after.index("def approved_outbox")
    after = after[:start] + '''def bind(path):
    journal = Journal(destination(path))
    with journal.connect() as db:
        verify_staged(db, stored_batch(db))
    return journal


''' + after[after.index("def valid_receipt", start):]
    replace('        row = db.execute("SELECT body,digest FROM outbox WHERE event_id=? AND run_id=?", (key, RUN_ID)).fetchone()',
            '        batch = stored_batch(db)\n'
            '        row = db.execute("SELECT body,digest FROM outbox WHERE event_id=? AND run_id=?",\n'
            '                         (key, batch["stream"]["run_id"])).fetchone()')
    start = after.index("def inbox(journal):")
    after = after[:start] + '''def inbox(journal):
    with journal.connect() as db:
        batch = stored_batch(db)
        rows = db.execute("""SELECT o.body,o.digest,i.delivered_at,i.body,i.digest
                             FROM inbox i JOIN outbox o ON o.event_id=i.event_id
                             ORDER BY o.sequence""")
        messages = []
        for notice, notice_sha, delivered_at, body, digest in rows:
            item = checked((notice, notice_sha))
            receipt = valid_receipt(checked((body, digest)), item["event_id"], notice_sha)
            need(receipt["delivered_at"] == delivered_at and item["run_id"] == batch["stream"]["run_id"],
                 "LOCAL_DELIVERY_RECEIPT_MISMATCH")
            messages.append({"kind": item["kind"], "period": item["period"],
                             "period_key": item["period_key"], "receipt": receipt})
    return {"scope": CHANNEL, "source_sha256": batch["checkpoint_sha256"], "batch": batch,
            "pending": batch["outbox_count"] - len(messages), "messages": messages}


''' + after[after.index("def strict_mapping", start):]
    replace('        answer = cnn.getresponse()\n        data = json.loads(answer.read())',
            '        answer = cnn.getresponse()\n        need(answer.status != 503, "LOCAL_RECEIVER_TEMPORARILY_UNAVAILABLE", 503)\n'
            '        data = json.loads(answer.read())')
    replace('        return data\n    finally:\n        cnn.close()',
            '        return data\n    except (OSError, HTTPException) as error:\n'
            '        raise DeliveryError("LOCAL_RECEIVER_UNAVAILABLE_RETRY_SAME_EVENT", 503) from error\n'
            '    finally:\n        cnn.close()')
    begin = after.index('def relay(port, limit, only=None):')
    end = after.index('    results = []\n', begin)
    after = after[:begin] + '''def relay(state, port, limit, only=None):
    need(1 <= port <= 65535 and 1 <= limit <= 256, "RELAY_PORT_OR_LIMIT_INVALID")
    marker, rows = read_worker(state)
    known = {key: seal for _, key, _, _, seal in rows}
    existing = exchange(port)
    need(existing["scope"] == CHANNEL and existing["batch"] == marker, "RECEIVER_NEEDS_SYNC")
    delivered = set()
    for row in existing["messages"]:
        receipt = row["receipt"]
        key = receipt["event_id"]
        need(key in known and key not in delivered, "RECEIVER_EVENT_SET_INVALID")
        valid_receipt(receipt, key, known[key])
        delivered.add(key)
    need(existing["pending"] == len(known) - len(delivered), "RECEIVER_PENDING_COUNT_INVALID")
    if only:
        need(only in known, "NOTICE_NOT_IN_APPROVED_SOURCE", 404)
        keys = [only]
    else:
        keys = [key for key in known if key not in delivered][:limit]
''' + after[end:]
    replace('    for verb in ("init", "read", "serve"):', '    for verb in ("sync", "read", "serve"):')
    replace('        if verb == "serve":', '        if verb == "sync":\n            child.add_argument("--worker-state", type=Path, required=True)\n        if verb == "serve":')
    replace('    sender.add_argument("--port",', '    sender.add_argument("--worker-state", type=Path, required=True)\n    sender.add_argument("--port",')
    replace('    if options.command in {"init", "read"}:\n        result = inbox(bind(options.db, initialize=options.command == "init"))\n    else:\n        result = relay(options.port, options.limit, options.event_id)',
            '    if options.command == "sync":\n        result = sync(Journal(destination(options.db)), options.worker_state)\n'
            '    elif options.command == "read":\n        result = inbox(bind(options.db))\n'
            '    else:\n        result = relay(options.worker_state, options.port, options.limit, options.event_id)')
    replace('    main()\n', '    try:\n        main()\n    except DeliveryError as error:\n'
            '        print(json.dumps({"error": str(error), "retryable": error.status == 503}), file=sys.stderr)\n'
            '        raise SystemExit(2 if error.status == 503 else 1) from error\n')
    (HERE / "local_delivery.py").write_text(after)
    patch = unified_diff(before.splitlines(keepends=True), after.splitlines(keepends=True),
                         "a/local_delivery.py", "b/local_delivery.py")
    (HERE / "local_delivery_growth.patch").write_text("".join(patch))
    wave12 = HERE.parent / "wave12"
    pins = {"worker.py": "d923312f78ff146a04851eb42cb44229c283952804c8944cefd2abbadaff5c8d",
            "calendar_adapter.py": "2b19cac8eef3a6234d113876d149247782906cb559046eb39bfb3bbfad69e418"}
    for name, digest in pins.items():
        wire = (wave12 / name).read_bytes()
        assert sha256(wire).hexdigest() == digest
        (HERE / name).write_bytes(wire)
    plan = json.loads((wave12 / "historical_plan.json").read_bytes())
    plan["plan_id"] = "wmt-2021-11-next-session-delivery-replay"
    plan["events"].insert(1, {"key": "november-8-next-trading-day", "scheduled_market_at": "2021-11-08T21:15:00Z",
                              "archive": "close_bundle.json"})
    (HERE / "historical_plan.json").write_text(json.dumps(plan, indent=2) + "\n")


if __name__ == "__main__":
    build()
