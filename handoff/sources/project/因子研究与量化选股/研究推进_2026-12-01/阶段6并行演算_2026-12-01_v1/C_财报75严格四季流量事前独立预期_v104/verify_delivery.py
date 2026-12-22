"""Verify the owned result and freeze without reopening financial input."""
import gzip
import hashlib
import json
from collections import Counter,defaultdict
from datetime import datetime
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
r=load('EXPECTED_READY.json')
ledger=load('read_ledger.json')
assert ledger['local_inputs']==ready['input_allowlist'] and ledger['opens_each']==1
assert sum(x['bytes'] for x in ledger['local_inputs'])==1400936
assert (H/'native.exit').read_text().strip()=='0' and r['pid']==57621
assert r['expected_rows']==pin(H/'expected_rows.ndjson.gz')
source_states=defaultdict(Counter)
keys=set()
quarters=Counter()
with gzip.open(H/'expected_rows.ndjson.gz','rt') as file:
    for line in file:
        row=json.loads(line)
        key=tuple(row[k] for k in ('security_id','source_id','period_id','component_id'))
        assert key not in keys
        keys.add(key)
        assert row['actual_available_at'] is row['actual_published_at'] is None
        assert row['raw_kind']=='rational_exact' and row['state'] in {'FINITE','SOURCE_NULL','HELD'}
        if row['state']=='FINITE':
            assert str(Fraction(row['raw_exact']))==row['raw_exact']
            assert datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at'])
        else:
            assert row['raw_exact'] is None
        source_states[row['source_id']][row['state']]+=1
        quarters['selected_strict4q_leaves']+=sum(bool(x.get('strict4q')) for x in row['used'])
        if row.get('branch_details'):
            assert row['used']==[x for dim in row['required_branches'] for x in row['branch_details'][dim]['used']]
            quarters['all_branch_strict4q_leaves']+=sum(bool(x.get('strict4q'))
                                                       for b in row['branch_details'].values() for x in b['used'])
sample=ready['exact_sample']
assert keys=={(f'SHARADAR:{v}',s,'202012','raw_exact') for v in sample['native_ids'] for s in sample['sources']}
assert source_states==r['source_states']
assert [r['states'][s] for s in ('FINITE','SOURCE_NULL','HELD')]==[980,68,302]
assert not r['strict4q_label_match_calendar_conflicts']
write('native_execution.json',dict(exec_chunk='b3f3ab',tty=True,unified_session_id=None,
     native_pid=r['pid'],native_exit=0,readback_keys=len(keys),readback_source_states=len(source_states),
     rss_peak_bytes=r['rss_peak_bytes'],local_files=3,total_local_bytes=1400936,quarter_lineage=quarters,
     public_failed_attempts=[
         {'chunk':'95dfa2','exit':1,'cause':'Checkpoint control bytes initially included in the body budget'},
         {'chunk':'933c6f','exit':1,'cause':'Sample control uses decision_at, not signal_at'}],
     public_final_chunk='32a170',artificial_checks=165,source_rows_opened=0,production_answers_opened=0))
members={p.name:pin(p) for p in sorted(H.iterdir()) if p.is_file()}
write('delivery_manifest.json',dict(status='C104_FIXED_SAMPLE_INDEPENDENT_EXPECTATIONS_FROZEN',
     members=members,scope={'sources':75,'natives':18,'keys':1350},native_pid=r['pid'],native_exit=0,
     checks=165,production_output_comparison_completed=False,effects=False))
print(pin(H/'delivery_manifest.json'))
print(pin(H/'EXPECTED_READY.json'))
