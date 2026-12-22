"""Verify the unchanged failed production against a separate native recheck."""
from pathlib import Path
import gzip,json,hashlib,sys

HERE=Path(__file__).resolve().parent
GOAL=HERE.parent
PIPE=GOAL.parent/'本地自动流水线_2026-12-03'
TASK='fiscal162.201206.201207'
sys.path.insert(0,str(GOAL/'fiscal_recovery08_posting'))
import posting08 as previous
old=previous.old

def verify(base):
    # Recheck immutable source and payload pins; never promote the old failed receipt.
    for path,digest in json.loads((HERE/'PINS.json').read_bytes()).items():
        assert hashlib.sha256(Path(path).read_bytes()).hexdigest()==digest,'SOURCE_DRIFT'
    readback=json.loads((HERE/'PAYLOAD_READBACK.json').read_bytes())
    for ref in readback['members']:old.checked(ref) if Path(ref['path']).suffix=='.json' else check_bytes(ref)
    product=old.checked(readback['production'])
    report=json.loads((HERE/'comparison_result.json').read_bytes())
    assert report['production']==readback['production'] and report['original_failed_check_preserved'] is True
    expected=old.checked(report['expectation']);old.checked(expected['source_candidate'])
    check_bytes(report['original_comparator'])
    policy=old.checked(product['policy'])
    assert policy['adapter_controls']['fiscal_comparator']==report['original_comparator']
    assert product['status']=='PRODUCED_AWAITING_INDEPENDENT_CHECK' and product['effects'] is False
    path=HERE/'native'/TASK
    launch=json.loads((path/'check.launch.json').read_bytes());exit=json.loads((path/'check.exit.json').read_bytes())
    assert launch['pid']==exit['pid']==report['pid'] and launch['identity']==exit['identity']
    assert launch['argv']==[str(GOAL.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(HERE/'check.py')]
    assert type(exit['native_exit']) is int and exit['native_exit']==0 and exit['source']=='OWN_SUBPROCESS_WAIT' and exit['reason'] is None
    assert launch['rss_cap']==2**31 and exit['peak_sampled_rss']<=launch['rss_cap']
    original=PIPE/'runtime/state/attempts'/TASK
    compute=json.loads((original/'compute-001/exit.json').read_bytes());failed=json.loads((original/'check-001/exit.json').read_bytes())
    attempt=json.loads((PIPE/'adapters/runs'/TASK/'attempt.json').read_bytes())
    assert compute['native_exit']==0 and compute['reason'] is None and compute['pid']==attempt['pid'] and failed['native_exit']==1
    mapping=json.loads((PIPE/'adapters/author_rule_v2/expectation_map.json').read_bytes())
    assert mapping['status']=='VERIFIED_ANNUAL_OVERLAP_EXPECTATION_MAP_V2' and mapping['effects'] is False
    versioned={};months={}
    for result in report['results']:
        period=result['period'];assert period in {'201206','201207'} and period not in months
        assert result['status']=='PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES' and result['difference_count']==0 and result['independent_cases']==2916
        assert result['effects'] is False and result['all_keys_independent_arithmetic'] is False
        e=expected['months'][period];ref=mapping['months'][period]['ready'];v=old.checked(ref)['months'][period]
        check_bytes(e['expected_rows']);check_bytes(v['expected_rows'])
        assert {k:x for k,x in e.items() if k!='expected_rows'}=={k:x for k,x in v.items() if k!='expected_rows'}
        assert gzip.decompress(Path(e['expected_rows']['path']).read_bytes())==gzip.decompress(Path(v['expected_rows']['path']).read_bytes()),'VERSIONED_EXPECTATION_VALUES_DIFFER'
        versioned[period]=ref
        month=readback['months'][period]
        assert month['keys']==result['keys'] and month['states']==result['states'] and e['decision_at']==v['decision_at']
        months[period]=dict(keys=result['keys'],states=result['states'],independent_cases=2916)
    assert set(months)=={'201206','201207'} and sum(m['keys'] for m in months.values())==751194
    rows,_=old.v1.previous.snapshot(base);row=rows[TASK]
    assert row['identity']==base['nodes'][TASK]['identity'] and row['state']=='failed'
    native=dict(compute=dict(exit=old.pin(original/'compute-001/exit.json')),check=dict(launch=old.pin(path/'check.launch.json'),exit=old.pin(path/'check.exit.json')))
    recovery=dict(schema_version=1,kind='original_failed_check_preserved_versioned_expectation_native_recheck',source_task_state=row['state'],original_sqlite_result_identity=row['result_identity'],independent_recovery_identity=old.sha(dict(report=old.pin(HERE/'comparison_result.json'),native=native)),evidence=old.pin(HERE/'PAYLOAD_READBACK.json'),independent_check=old.pin(HERE/'comparison_result.json'),original_failed_check=old.pin(original/'check-001/exit.json'),native=native,policy=product['policy'],versioned_expectations=versioned,comparator=report['original_comparator'],payload_pins=readback['members'],all_keys_independent_arithmetic=False,effects=False)
    return dict(task_id=TASK,identity=row['identity'],sqlite_result_identity=row['result_identity'],result_origin='STANDALONE_MIXED_RECOVERY',months=months,structure_keys=751194,prespecified_numeric_cases=5832,all_keys_independent_arithmetic=False,recovery=recovery,effects=False)

def check_bytes(ref):
    assert old.pin(Path(ref['path']))==ref,'EVIDENCE_PIN_DRIFT'

if __name__=='__main__':
    context,_=old.lc.load();record=verify(context['base'])
    (HERE/'VERIFIED_RECORD.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
    print('Verified original 751194 keys and 5832 samples; not formally posted')
