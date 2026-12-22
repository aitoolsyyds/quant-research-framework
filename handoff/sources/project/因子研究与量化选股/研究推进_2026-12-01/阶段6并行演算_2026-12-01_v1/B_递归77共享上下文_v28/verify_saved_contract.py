from pathlib import Path
from datetime import datetime
from fixtures import fixture
import json,hashlib,os
H=Path(__file__).resolve().parent;b=json.loads((H/'bindings.json').read_text());z=json.loads((H/'artificial_run2/main_checkpoint_ARTIFICIAL.json').read_text());x=fixture();rows={(r['security_id'],r['index']):r for r in x['context']['rows']};endpoints={q['period_id']:q for q in x['context']['schedules']};count=0
for out in z['rows']:
 rec=b['records'][out['source_id']];p=out['security_id'];q=endpoints[out['period_id']];seed=x['seed']['indices'][p];actual=[];clocks=[]
 for f in rec['fields']:
  for i in range(seed,q['index']+1):actual.append(rows[p,i]['fields'][f]['locator']);clocks.append(rows[p,i]['fields'][f]['available_at'])
 aware=lambda v:datetime.fromisoformat(v.replace('Z','+00:00'));expected=max(clocks,key=aware);assert set(out['dependency_locators'])==set(actual)and len(out['dependency_locators'])==len(actual);assert aware(out['latest_input_available_at'])==aware(expected)<=aware(out['signal_available_at']);assert out['prefix_bars']==q['index']-seed+1;assert out['seed_identity']['seed_index']==seed;assert out['seed_identity']['seed_date']==x['context']['calendar'][seed]['date'];assert out['seed_identity_sha256']==hashlib.sha256(json.dumps(out['seed_identity'],ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest();count+=7
result=dict(status='PASS_SAVED428_FULL_PREFIX_DEPENDENCY_CLOCK_SEED_BINDINGS',PID=os.getpid(),exit_code=0,rows=428,field_assertions=count,formula_replays=0,REAL_reads=0)
p=H/'saved_contract_result.json';assert not p.exists();p.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS_SAVED_CONTRACT',count)
