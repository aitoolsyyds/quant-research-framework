"""Validate the typed artificial output and freeze the A64 delivery."""
from collections import Counter
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
import json
import math

ROOT = Path(__file__).resolve().parent
OUTPUT_FILES = {'delivery_manifest.json', 'READY.json'}


def read(name):
    return json.loads((ROOT/name).read_text())


def put(name, value):
    (ROOT/name).write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True)+'\n')


def pin(path):
    data = path.read_bytes()
    return dict(path=str(path.relative_to(ROOT)), bytes=len(data), sha256=sha256(data).hexdigest())


def main():
    verified = read('verification.json')
    rows = read('artificial_outputs.json')
    assert len(rows) == 12
    assert verified['checks_passed'] == 250 and verified['checks_failed'] == 0
    assert len({(r['source_id'], r['period_id'], r['security_id']) for r in rows})==12
    for r in rows:
        assert r['origin']=='ARTIFICIAL' and r['actual_published_at'] is None and r['actual_available_at'] is None
        rational = r['raw_exact_rational_diagnostic']
        tag = r['raw_value']
        if r['value_kind']=='decimal80_text':
            value = Decimal(tag['decimal80'])
            t = value.as_tuple()
            assert value.is_finite() and [t.sign,list(t.digits),t.exponent]==tag['tuple']
        else:
            value = float.fromhex(tag['float64_hex'])
            assert math.isfinite(value) and value.hex()==float(Fraction(*rational['fraction'])).hex()
    sizes = {x['path']: x['bytes'] for x in read('public_input_pins.json')}
    per_phase = []
    for i, exitcode, tool, session in [(1,1,'4c8c20',None), (2,0,'109b3a',92103),
                                       (3,0,'d2ec6e',7018), (4,1,'bd7e26',13547), (5,0,'23c840',39632)]:
        folder = f'retained_v{i}' if i<5 else '.'
        relative = folder+'/verification.json'
        if i==4:
            orig = (ROOT/relative).read_text()
            result, end = json.JSONDecoder().raw_decode(orig)
            assert orig[end:] == '\\n'
        else:
            result = read(relative)
        per_phase.append(dict(pid=result['pid'], exit_code=exitcode, tool_chunk=tool,
             session=session, log=f'run_v{i}.log', evidence_directory=folder,
             checks_passed=result['checks_passed'], checks_failed=result['checks_failed'],
             consumed_project_modules=result['approved_project_opens'], explicit_pin_bytes=result['manual_pin_reads_bytes'],
             import_source_bytes=sum(sizes[x] for x in result['approved_project_opens']),
             peak_rss_bytes=result['peak_rss_bytes']))
    put('execution_receipt.json', dict(scope='ARTIFICIAL_ONLY', attempts=per_phase,
        earlier_freeze_errors=['retained_v3/freeze_failure.json','retained_v4/freeze_ledger_note.json'],
        cwd=str(ROOT), command='OPENBLAS_NUM_THREADS=2 OMP_NUM_THREADS=2 /Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python -B verify.py',
        final_process_rows=len(rows), serialized_readback_count=len(rows),
        key_state_counts=dict(Counter(r['value_status'] for r in rows)),
        paid_or_real_numeric_opens=0, old_answers_opens=0, effect_tests=0, all_standard_library_native_io_measured=False))
    files = [pin(f) for f in sorted(ROOT.rglob('*')) if f.is_file() and f.name not in OUTPUT_FILES]
    artifact_bytes = sum(x['bytes'] for x in files)
    assert artifact_bytes < 16*1024**2
    put('delivery_manifest.json', dict(version='A64_HISTORY_BETA_ARTIFICIAL_SUPPLY_V1',
        applied_rule='FORMAL_CALCULATION_COMMON_RULES_V1', status='READY_FOR_INDEPENDENT_ARTIFICIAL_QA',
        source_ids=sorted({r['source_id'] for r in rows}), members=files, output_rows=12,
        readback={'key_count':12, 'unique_keys':True, 'codec_types_roundtrip':True},
        public_input_pins='public_input_pins.json', real_execution=False, effect_test_execution=False))
    put('READY.json', dict(status='READY_FOR_INDEPENDENT_ARTIFICIAL_QA', manifest=pin(ROOT/'delivery_manifest.json'),
        final_artificial_run=pin(ROOT/'execution_receipt.json'), scope='three adopted calculation versions, artificial only'))
    assert all(pin(ROOT/item['path'])==item for item in read('delivery_manifest.json')['members'])
    print(json.dumps(dict(files=len(files), bytes=artifact_bytes, ready=pin(ROOT/'READY.json'),
        manifest=pin(ROOT/'delivery_manifest.json'), peak_rss_bytes=verified['peak_rss_bytes'],
        cumulative_explicit_pin_and_module_bytes=sum(x['explicit_pin_bytes']+x['import_source_bytes'] for x in per_phase)),
        ensure_ascii=False))


if __name__ == '__main__':
    main()
