"""Replay the verified V3 daily, descriptor, parent and monthly binding fixtures for wave16."""
import ast
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

source = Path(__file__).resolve().parent.with_name("wave15")/"verify_interface.py"
original = source.read_bytes()
assert sha256(original).hexdigest()=="be54660a5c8d79e75ae2090c2731aafd4607ccd7235cd82287d24f76f4f1472d"


def past_pair_binder(L):
    source = L.S.PARALLEL/"monthly/wave26/pair_candidate.py"
    script = source.read_text(encoding="utf-8")
    assert sha256(script.encode()).hexdigest()=="1d4a93a23105047697c011efb11376891e48e9f57d9b867adc1b2d4c772c85c7"
    function, = [part for part in ast.parse(script).body
                 if isinstance(part,ast.FunctionDef) and part.name=="paired_contract"]
    def checked(ref):
        L.S.match(ref)
        return Path(ref["path"])
    env = dict(checked=checked,read=L.S.read,need=L.require,MONTH=L.MONTH,PHASES=L.PHASES,REAL_LOCK=L.R.LOCK,Path=Path)
    exec(compile(ast.Module(body=[function],type_ignores=[]),str(source),"exec"),env)
    return SimpleNamespace(paired_contract=env["paired_contract"])


def queue_examples(L,snapshot):
    record,order = L.P.select_scope(snapshot)
    assert record["task"] == L.TASK and order["previous_event"]["task_id"]==L.PRIOR
    raw = snapshot["raw"]
    line = (json.dumps(order["previous_event"],ensure_ascii=False)+chr(10)).encode()
    duplicate = {"raw":raw | {L.H.L.EVENTS:raw[L.H.L.EVENTS]+line}}
    try:
        L.P.select_scope(duplicate)
    except AssertionError:
        return dict(selected=L.TASK,already_booked_predecessor_excluded=L.PRIOR,duplicate_official_event_rejected=True,
                    candidate_slot=order["ordinal"],missing_bucket_years=order["missing_bucket_years"])
    raise AssertionError("A duplicate official bucket-year was admitted")


program = original.decode()
changes = (
    ('MONTH = LANES / "monthly/wave26"','MONTH = LANES / "monthly/wave27"'),
    ('str(HERE / "launch57.py")','str(HERE / "launch58.py")'),
    ('gate.pin(HERE/"launch57.py")','gate.pin(HERE/"launch58.py")'),
    ('L.S.pin(HERE/"launch57.py")','L.S.pin(HERE/"launch58.py")'),
    ('"EXACT_DAILY57_MONTH43_V3_JOINT_WINDOW"','"EXACT_DAILY58_MONTH33_2016_V3_JOINT_WINDOW"'),
    ('"synthetic-daily-57-2023"','"synthetic-daily-58-2023"'),
    ('    baseline = L.H.raw_formal()','    baseline = L.H.raw_formal()\n    ordinal = queue_examples(L,baseline)'),
    ('PASS_EXACT_DAILY57_V3_ADMISSION_AND_PRIVATE_REGRESSION','PASS_EXACT_DAILY58_V3_ADMISSION_AND_PRIVATE_REGRESSION'),
    ('original_parent_fixtures=parent,controller_slot_issued=False','original_parent_fixtures=parent,formal_slot_examples=ordinal,controller_slot_issued=False'),
    ('binder = at(MONTH/"pair_candidate.py","_actual_month43_pair_binder")','binder = past_pair_binder(L)'),
    ('MONTH43_PAIR_BINDER_READBACK.json','MONTH33_2016_PAIR_BINDER_READBACK.json'),
    ('actual_month43_pair_binder_readback','original_v3_month33_2016_pair_binder_readback'),
)
for before,after in changes:
    assert program.count(before)==1,before
    program=program.replace(before,after)
exec(compile(program,__file__+":pinned_v3_successor","exec"))
