"""Read back all owned outputs only and freeze the complete run, including failed attempt."""
import gzip
import hashlib
import json
from collections import Counter,defaultdict
from datetime import datetime
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

H=Path(__file__).resolve().parent
def load(name):
    return json.loads((H/name).read_bytes())
def write(name,obj):
    with (H/name).open('x') as file:
        json.dump(obj,file,ensure_ascii=False,indent=2)
        file.write('\n')
def pin(p):
    raw=p.read_bytes()
    return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())

ready=load('CODE_READY.json')
result=load('EXPECTED_READY.json')
ledger=load('read_ledger.json')
assert ledger['local_inputs']==ready['input_allowlist'] and ledger['opens_each']==1
assert ledger['cumulative_local_sample_body_bytes']==2797914
assert ledger['cumulative_local_checkpoint_control_bytes']==3958
assert (H/'native.exit').read_text().strip()=='0' and result['pid']==59421
assert (H/'attempt01/native.exit').read_text().strip()=='1'
assert result['expected_rows']==pin(H/'expected_rows.ndjson.gz')
assert ready['artificial_checks']==34
source_states=defaultdict(Counter)
keys=set()
num_types=Counter()
unobserved_count=0
with gzip.open(H/'expected_rows.ndjson.gz','rt') as file:
    for line in file:
        row=json.loads(line)
        key=tuple(row[k] for k in ('security_id','source_id','period_id','component_id'))
        assert key not in keys
        keys.add(key)
        assert row['actual_available_at'] is row['actual_published_at'] is None
        assert row['state'] in {'FINITE','SOURCE_NULL','HELD'}
        if row['state']=='FINITE':
            if row['raw_kind']=='rational_exact':
                assert row['numeric_comparison']=='exact_fraction' and str(Fraction(row['raw_exact']))==row['raw_exact']
            else:
                assert row['raw_kind']=='decimal100_reference' and Decimal(row['raw_exact']).is_finite()
                assert row['numeric_comparison']=='abs1e-12_plus_rel1e-12'
            assert datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at'])
            num_types[row['raw_kind']]+=1
        else:
            assert row['raw_exact'] is None
        source_states[row['source_id']][row['state']]+=1
        if row['branch_details']:
            assert row['used']==[x for dim in row['required_branches'] for x in row['branch_details'][dim]['used']]
            for branch in row['branch_details'].values():
                for position in branch['unobserved_slots']:
                    assert position['provider_source_null_asserted'] is False and position['physical_ordinal'] is None
                    unobserved_count+=1
sample=ready['exact_sample']
assert keys=={(f'SHARADAR:{v}',s,'202012','raw_exact') for v in sample['native_ids'] for s in sample['sources']}
assert source_states==result['source_states'] and unobserved_count==result['model_missing_slots']
assert result['states']=={'HELD':29,'FINITE':41,'SOURCE_NULL':2}
write('native_execution.json',dict(tty=True,unified_session_id=None,native_pid=result['pid'],
      native_exit=0,successful_exec_chunk='ecca3a',initial_failed_exec_chunk='689636',failed_native_pid=59350,
      failed_exit=1,failed_run_reusable_rows=0,failed_stage='wrong function name after sample opened',
      readback_keys=len(keys),source_states=source_states,finite_numeric_types=num_types,
      sample_body_total_bytes=2797914,checkpoint_control_total_bytes=3958,opens_per_attempt_each=1,
      sample_io_attempts=2,rss_peak_bytes=result['rss_peak_bytes'],public_tests=34,real_source_opens=0,
      original_prepared_opens=0,production_values_opened=0,effects=False))
members={str(p.relative_to(H)):pin(p) for p in sorted(H.rglob('*')) if p.is_file()}
write('delivery_manifest.json',dict(status='C105_FIXED_SAMPLE_INDEPENDENT_EXPECTATIONS_FROZEN',
     members=members,scope={'sources':4,'natives':18,'keys':72},native_pid=result['pid'],native_exit=0,
     checks=34,production_output_comparison_completed=False,effects=False))
print(pin(H/'delivery_manifest.json'),pin(H/'EXPECTED_READY.json'),num_types,len(members))
