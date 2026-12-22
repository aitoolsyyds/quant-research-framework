"""Allow read-only custody through this exact pair's interrupted formal journal."""
import ast
from hashlib import sha256
import json

import transaction as T
from contract import HERE, need, pin, read_pin, rebind
import fiscal_gate as F
from reuse import pinned

GATE_SHA = "c7aa9639852d797fb80e6a5859a9bd7612fd756f60af3f5d393e125480b6e185"


def known_recovery(control, work, before):
    active = work / "active.json"
    if not active.is_file():
        return False
    header = read_pin(pin(active))
    if header.get("tasks") != T.ORDER:
        return False
    need(header["schema_version"] == 1 and header["ctl"] == str(control)
         and set(header["files"]) == set(F.NAMES)
         and set(header["before"]) == set(header["after"]) == set(F.NAMES)
         and header["before"] == {name: item["sha256"] for name, item in before.items()}
         and header["before"][F.INDEX] == header["after"][F.INDEX],
         "DAY04_MONTH43_RECOVERY_BASELINE_DRIFT")
    observed = {name: pin(control/name)["sha256"] for name in F.NAMES}
    need(all(val in (header["before"][name], header["after"][name]) for name, val in observed.items()),
         "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
    staged = {name: (work/"staging"/name).read_bytes() for name in F.NAMES}
    need({name: sha256(body).hexdigest() for name, body in staged.items()} == header["after"],
         "DAY04_MONTH43_BROKEN_STAGED_EXPORT")
    prefix_size = before[F.EVENTS]["bytes"]
    event_bytes = staged[F.EVENTS]
    need(sha256(event_bytes[:prefix_size]).hexdigest() == before[F.EVENTS]["sha256"],
         "DAY04_MONTH43_RECOVERY_EVENT_PREFIX_DRIFT")
    suffix = [json.loads(line) for line in event_bytes[prefix_size:].splitlines()]
    need([(row["event"], row["slots"]) for row in suffix] == list(zip(T.EVENTS, ([k] for k in T.ORDER), strict=True))
         and all(row["effects"] is False for row in suffix), "DAY04_MONTH43_WRONG_RECOVERY_PAIR_EVENTS")
    return True


def recoverable_stage():
    ref = pin(HERE / "PREDECESSORS.json")
    stage = read_pin(ref)
    return known_recovery(F.CONTROL, F.JOURNAL, stage["books"])


def historical_reader():
    source = pinned(HERE / "fiscal_gate.py", GATE_SHA)
    original, = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name == "books"]
    former = 'if (JOURNAL / "active.json").exists():'
    method = ast.get_source_segment(source, original)
    need(method.count(former) == 1, "EXACT_PREDECESSOR_FORMAL_JOURNAL_SITE_CHANGED")
    amended = method.replace(former, 'if (JOURNAL / "active.json").exists() and not recoverable_stage():')
    env = F.__dict__ | {"recoverable_stage": recoverable_stage}
    exec(compile(amended, str(HERE/"fiscal_gate.py"), "exec"), env)
    return rebind(F.custody, books=env["books"])


def historical_fiscal(lock, formal):
    custody = historical_reader()
    actual = custody(historical=True)
    need(actual["shared_lock"] == lock and actual["fiscal"]["final"] == formal,
         "EXACT_FISCAL134_AND_CROSS048_056_HISTORICAL_CHAIN")
    stage = read_pin(pin(HERE / "PREDECESSORS.json"))
    handoff = F.handoff(actual)
    need(stage["shared_lock"] == lock and F.handoff(stage) == handoff,
         "DAY04_MONTH43_STAGED_HISTORICAL_PREDECESSOR_DRIFT")
    return handoff
