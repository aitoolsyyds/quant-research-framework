"""Map frozen successful A87 receipts into the B76 comparison shape."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path


HERE=Path(__file__).resolve().parent
A87=HERE.parent/'A_MONTH61桶08余13年真实核算_v87'
READY_SHA='8d6aae4c046bfa161748cc2a3bee89df5414070f1169daa6759430a4daaf177b'


def read(path,reference=None):
    blob=path.read_bytes()
    pin=dict(path=str(path),bytes=len(blob),sha256=sha256(blob).hexdigest())
    if reference is not None:
        assert reference==pin
    return json.loads(blob),pin


def write(path,doc):
    blob=(json.dumps(doc,ensure_ascii=False,sort_keys=True,indent=2)+'\n').encode()
    with path.open('xb') as f:
        f.write(blob)
    return dict(path=str(path),bytes=len(blob),sha256=sha256(blob).hexdigest())


def adapt(year):
    old,pin=read(A87/'year_receipts'/f'{year}.json')
    assert old['native_exit']==0 and old['exact_planned_keys'] is True
    assert not old['failure_receipts'] and not old['uncommitted_attempts']
    release,_=read(Path(old['release']['path']),old['release'])
    plan,_=read(Path(old['plan']['path']),old['plan'])
    assert year==old['year']==release['year'] and release['bucket']==8
    assert old['committed_keys']==old['expected_keys']==release['expected_keys']
    assert old['actual_key_sha256']==release['batch_key_sha256']
    assert old['plan']==release['batch_plan'] and old['run_path']==release['run_path']
    assert release['independent_expectations_sha256']==READY_SHA
    output=old['all_linked_output_pins']
    refs={p['path']:p for p in output}
    assert len(refs)==len(output) and sum(p['bytes'] for p in output)==old['linked_output_bytes']
    commits=old['parts']
    parts={x['part']:x for x in commits}
    root=Path(old['run_path'])
    expected_paths=set()
    states=Counter()
    for phase,step in plan['phase_keys'].items():
        for member in step['microbatches']:
            tag=f'{phase}_{member["sequence"]:02d}'
            row=parts[tag]
            assert row['key_sha256']==member['expected_canonical_key_sha256'] and row['keys']==member['keys']
            assert row['phase']==phase and refs[row['commit']['path']]==row['commit']
            expected_paths.update(str(root/'baseline'/tag/f'{kind}.parquet') for kind in (
                'facts','dictionaries','atoms','paths','derived','graphs','states'))
            expected_paths.add(str(root/'baseline'/tag/'commit.json'))
            states.update(row['states'])
    for native in plan['exact_scope']['native_ids']:
        expected_paths.update(str(root/'native_coordinates'/f'{native}.{ext}') for ext in ('parquet','json'))
    assert set(refs)==expected_paths and states==old['states']
    return dict(year=year,bucket=8,run_path=old['run_path'],identity=old['identity'],pid=old['pid'],
        native_exit=old['native_exit'],plan=old['plan'],prepared_input=release['prepared_manifest'],
        release=old['release'],exact_planned_keys=True,expected_keys=old['expected_keys'],actual_keys=old['committed_keys'],
        key_sha256=old['actual_key_sha256'],phase_keys={p:x['keys'] for p,x in plan['phase_keys'].items()},
        states=old['states'],output_pins=output,output_pinned_bytes=old['linked_output_bytes'],commits=commits,
        part_failures=[],uncommitted_attempts=[],original_A87_year_receipt=pin)


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--output',type=Path,default=HERE)
    ap.add_argument('years',nargs='+',type=int)
    args=ap.parse_args()
    assert len(args.years)==len(set(args.years)) and 1<=len(args.years)<=2
    output=args.output.resolve()
    assert output==HERE or output.parent==HERE
    if output!=HERE:
        output.mkdir()
    batches=[adapt(year) for year in args.years]
    status='SUCCESSFUL_A87_YEARS_METADATA_ONLY_AWAITING_B76_COMPARISON'
    product=write(output/'production_result.json',dict(status=status,batches=batches,effects_started=False,
        original_value_body_reads=0,output_bytes_copied=0,num_independently_compared_here=0))
    manifest=write(output/'delivery_manifest.json',dict(status=status,files=[product],
        source_A87_year_receipts=[x['original_A87_year_receipt'] for x in batches]))
    inventory=write(output/'candidate_result_readset.json',dict(
        status='METADATA_INVENTORY_NOT_A_READ_AUTHORITY',B75_expected_ready_sha256=READY_SHA,efficacy=False,
        years=[dict(year=y,manifest=manifest,production_result=product) for y in args.years]))
    print(json.dumps(dict(manifest=manifest,product=product,inventory=inventory,years=args.years),ensure_ascii=False))


if __name__=='__main__':
    main()
