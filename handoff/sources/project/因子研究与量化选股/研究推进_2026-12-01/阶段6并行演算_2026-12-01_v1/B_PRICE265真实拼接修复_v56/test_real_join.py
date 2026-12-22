"""Exercise both original and repaired REAL join using only in-memory numbers."""
from datetime import date
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import resource
import sys
from types import SimpleNamespace

import pyarrow as pa


def main(module_path):
    spec = spec_from_file_location('price_native_under_test', module_path)
    m = module_from_spec(spec)
    sys.modules[spec.name] = m
    spec.loader.exec_module(m)
    base = module_path.parent.parent / 'B_PRICE265原生供给与open读集_v54'
    binding_file = m.B52 / 'prepared_binding.json'
    plan_file = base / 'open_projection_plan.json'
    allowed = {module_path, plan_file, binding_file, m.B52 / 'delivery_manifest.json'}
    reads = []
    def audit(event, args):
        if event != 'open' or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if not path.is_relative_to(base.parents[2]):
            return
        if path not in allowed:
            raise AssertionError(f'Unexpected data or control read: {path}')
        reads.append((str(path),path.stat().st_size))
    sys.addaudithook(audit)

    binding = json.loads(binding_file.read_bytes())
    plan_sha = sha256(plan_file.read_bytes()).hexdigest()
    run_id = '1'*32
    pid, day, ordinal = 107345, date(2020, 12, 31), 123
    last_session = dict(date='2020-12-31',close_at='2020-12-31T21:00:00+00:00',
                        input_ready_at='2021-01-04T21:00:00+00:00')
    target_row = {'locator':'A61_REAL:P:7:12:123'}
    all_rows = {pid:{day:target_row, date(2010, 1, 4):{'locator':'SYNTHETIC_OUTSIDE_SCOPE:999'}},
                197642:{day:{'locator':'SYNTHETIC_ALXN_EXCLUDED:1000'}}}
    synthetic_supply = SimpleNamespace(describe=lambda:binding['manifest'],
        fingerprint=lambda:binding['prepared_fingerprint'], _parts=([last_session],None,all_rows))
    api = SimpleNamespace(origin=m.REAL)
    table = pa.table(dict(permaticker=[pid],date=pa.array([day],type=pa.date32()),
                          source_row_id=[ordinal],open=[42.25]))
    def receipt(input_table):
        return dict(state='EXHAUSTED_SUCCESS',open_plan_sha256=plan_sha,origin=m.REAL,
                    projection_run_id=run_id,b51_projection_run_id='6b9fcf3a7a1c49dd83be12172ccff099',
                    projection_rows=input_table.num_rows,open_content_sha256=m.open_content_sha(input_table))
    def join(input_table, receipt_overrides=None, current=run_id):
        return m.accepted_real_parts(api,synthetic_supply,input_table,
                                     dict(receipt(input_table),**(receipt_overrides or {})),
                                     current_projection_run_id=current)

    # Require the original entry point to reach and return the exact four outputs.
    cal, scoped, index, provenance = join(table)
    assert cal == [dict(date=last_session['date'],close_at=last_session['close_at'],
                        ready_at=last_session['input_ready_at'])]
    assert len(scoped) == 14 and scoped[pid] == {day:target_row} and 197642 not in scoped
    assert index == {(pid,day,ordinal):42.25}
    assert provenance['origin'] == m.REAL
    assert provenance['base_supply_sha'] == binding['prepared_fingerprint']
    assert provenance['open_projection_sha'] == m.open_content_sha(table)
    checks = ['exact_return_calendar_original_key_scope_and_provenance']

    null_table = table.set_column(3,'open',pa.array([None],type=pa.float64()))
    assert join(null_table)[2] == {(pid,day,ordinal):None}
    checks.append('typed_arrow_null_passes_through_join')
    wrong_key = table.set_column(2,'source_row_id',pa.array([ordinal+1],type=pa.int64()))
    for name, fn, error in (
        ('bad_ordinal',lambda:join(wrong_key),'OPEN_EXACT_B51_OBSERVED_KEY_MATCH'),
        ('stale_projection',lambda:join(table,current='2'*32),'OPEN_RECEIPT_EXACT_FRESH_SCOPE'),
        ('wrong_digest',lambda:join(table,{'open_content_sha256':'0'*64}),'EXACT_OPEN_TYPED_CONTENT_DIGEST'),
    ):
        try:
            fn()
        except ValueError as exc:
            assert str(exc) == error,(name,str(exc))
            checks.append(name)
        else:
            raise AssertionError(f'Expected failure for {name}')
    print(json.dumps(dict(state='PASS_REAL_JOIN_FUNCTION_WITH_ARTIFICIAL_NUMERICAL_INPUTS',
                          pid=os.getpid(),checks=checks,control_reads=reads,
                          peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                          actual_source_value_reads=0,real_formula_invocations=0),ensure_ascii=False))


if __name__ == '__main__':
    print(f'pid={os.getpid()} module={sys.argv[1]}',file=sys.stderr,flush=True)
    main(Path(sys.argv[1]).resolve())
