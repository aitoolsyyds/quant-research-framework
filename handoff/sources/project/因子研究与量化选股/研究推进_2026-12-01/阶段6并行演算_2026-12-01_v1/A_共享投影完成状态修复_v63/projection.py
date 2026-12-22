"""A61 projection with a fresh completion record per iterator invocation."""
import importlib.util
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

A61 = Path(__file__).resolve().parent.parent / "A_首批61共享行情投影_v61" / "projection.py"
A61_SHA = "913b5895e548d7e075c48fe4c1256b2915d902c88c56345b5696a1cf18691fac"
raw = A61.read_bytes()
if sha256(raw).hexdigest() != A61_SHA:
    raise ValueError("A61 projection binding drift")
spec = importlib.util.spec_from_file_location("_a63_a61_bound_projection", A61)
a61 = importlib.util.module_from_spec(spec)
exec(compile(raw, str(A61), "exec"), vars(a61))

bind_a60_plan = a61.bind_a60_plan
COLUMNS = a61.COLUMNS


def iter_projection(plan, descriptor, legacy, ranges, *, native_ids, start, end, model_id,
                    as_of, limits, ledger, batch_size=4096):
    """Start a fresh ledger immediately. Consumers commit only after exhaustion."""
    run_id = uuid4().hex
    ledger.clear()
    ledger.update(run_id=run_id, complete=False)
    current = {}
    stream = a61.iter_projection(
        plan, descriptor, legacy, ranges, native_ids=native_ids, start=start, end=end,
        model_id=model_id, as_of=as_of, limits=limits, ledger=current, batch_size=batch_size)

    def publish(complete):
        if ledger.get("run_id") == run_id:
            ledger.update(current, complete=complete)

    def consume():
        completed = False
        try:
            for batch in stream:
                publish(False)
                yield batch
            completed = current.get("complete") is True
        finally:
            try:
                stream.close()
            finally:
                publish(completed)

    return consume()
