"""Executor replay of C60's public 67-grid probes plus warm-cache scheduling."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import json
import os
import resource
import sys

H=Path(__file__).resolve().parent
N=H.parent
C59=N/'C_B48跨日期人工独立验收_v59'
mf=(C59/'delivery_manifest.json').read_bytes()
assert sha256(mf).hexdigest()=='c7b3c5135cc659ab4d25a82e8cb66b83ade1156a446b540d7808a159e409a501'
helper_path=C59/'verify.py'
pin=next(r for r in json.loads(mf)['files'] if r['path']==str(helper_path))
body=helper_path.read_bytes()
assert len(body)==pin['bytes'] and sha256(body).hexdigest()==pin['sha256']
helper=ModuleType('public_fixture')
helper.__file__=str(helper_path)
exec(compile(body,str(helper_path),'exec'),vars(helper))

def audit(event,args):
    if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
        path=Path(os.fsdecode(args[0])).absolute()
        if path.is_relative_to(H):
            if path.name not in ('scoped.py','component_reuse.py','public_pins.json','c60_replay_result.json'):
                raise RuntimeError('UNEXPECTED_OWN_OPEN:'+str(path))
            return
    helper.audit(event,args)
sys.addaudithook(audit)
pins=json.loads((H/'public_pins.json').read_bytes())
helper.ALLOWED.update(Path(r['path']) for r in pins.values())
c58=helper.manifest(helper.C/'delivery_manifest.json','de04aae0209fbd1e1532c188bb7121b9a487c7686867107a9bdedc79e36c0341')
cases=json.loads(helper.blob(helper.C/'artificial_cases.json',c58['artificial_cases.json']))
helper.execute('component_reuse',H/'component_reuse.py',(H/'component_reuse.py').read_bytes())
mod=helper.execute('scoped',H/'scoped.py',(H/'scoped.py').read_bytes())
api=mod.API()
packet,schedules=helper.make_packet(api,mod,cases)
sid=packet['ids'][0]
HL='JKP-EXT251:rvolhl_21d'
RF='JKP153:rmax1_21d'
PRC='OSAP:2026.10:Price'
sources=[HL,RF,PRC]
checks={}
def check(name,value):
    checks[name]=bool(value)

def projection(end):
    p=deepcopy(packet)
    p['ids']=[sid]
    lo='2019-10-01'
    p['sessions']=[r for r in p['sessions'] if lo<=r['date']<=end]
    p['rows']=[r for r in p['rows'] if r['security_id']==sid and lo<=r['date']<=end]
    p['reference']['ff3']['rows']=[r for r in p['reference']['ff3']['rows'] if lo<=r['date']<=end]
    months={'201910','201911','201912','202001'}
    p['reference']['rf']['rows']=[r for r in p['reference']['rf']['rows'] if r['month'] in months and r['month']<end[:7].replace('-','')]
    return p

q=[dict(schedules[0],output_ids=[sid])]
small=projection('2020-01-02')
assert len(small['rows'])==67
p=api.prepare(small)
s=api.bind(p,q,sources)
clean=api.calculate(p,s)
check('C60_exact_67_grid_three_finite',len(clean)==3 and all(r['state']=='FINITE' for r in clean))
def reject(fn):
    try:
        fn()
    except ValueError as e:
        return str(e)=='PREPARED_INPUT_MUTATED'
    return False
def probe(name,obj,key,new):
    prior=obj[key]
    obj[key]=new
    try:
        check(name+'_existing_scope',reject(lambda:api.calculate(p,s)))
        check(name+'_rebind',reject(lambda:api.bind(p,q,sources)))
    finally:
        obj[key]=prior
    check(name+'_restore_exact',mod.hash_object(api.calculate(p,s))==mod.hash_object(clean))

dr=next(x for x in p.hl_daily[sid][1] if x['date']=='2019-12-10')
probe('C60_HL_sigma',dr,'sigma',dr['sigma']+1)
entry=next(iter(p._rf.gate_cache.values()))
probe('C60_RF_verdict',entry,'status','ARTIFICIAL_C60_CHANGED_GATE')
for key in ('economic_dependency_end','research_use_not_before'):
    probe('C60_RF_'+key,entry,key,'2020-01-03T21:00:00+00:00')
per=entry['periods'][0]
probe('C60_RF_nested_period_clock',per,'research_use_not_before','2020-01-03T21:00:00+00:00')
d='2019-12-10'
probe('C60_RF_index',p._rf.index,d,p._rf.index[d]+1)
probe('C60_advertised_input_hash',vars(p),'input_hash','a'*64)
probe('C60_advertised_reference_hash',vars(p),'reference_hash','b'*64)

big=projection('2020-02-03')
q2=dict(period_id='202001',observation_endpoint='2020-01-31',score_at='2020-02-03T21:00:00+00:00',output_ids=[sid])
def run(prepared,qs):
    return api.calculate(prepared,api.bind(prepared,qs,sources))
def semantic(rows):
    return {helper.key(r):helper.comparable(r) for r in rows}
first=api.prepare(big)
early=run(first,q);later=run(first,[q2]);early2=run(first,q)
check('early_then_extend_then_early_unchanged',semantic(early)==semantic(early2) and first.hl_calls==2)
second=api.prepare(big)
late_first=run(second,[q2]);early_after=run(second,q)
check('late_then_early_reuses_one_prefix',semantic(early)==semantic(early_after) and semantic(later)==semantic(late_first) and second.hl_calls==1)
batch=run(api.prepare(big),q+[q2])
check('cold_warm_forward_reverse_full_key_equal',semantic(early+later)==semantic(batch))
returned=run(second,q)
next(r for r in returned if r['source_id']==RF)['dependency_locators'].clear()
check('mutate_previous_return_does_not_change_replay',semantic(run(second,q))==semantic(early))
check('public_bootstrap_once',all(helper.READS[r['path']]==1 for r in pins.values()))
failed=[k for k,v in checks.items() if not v]
res=dict(status='PASS_C60_EXECUTOR_REPLAY' if not failed else 'FAIL',pid=os.getpid(),exit=2 if failed else 0,
         checks=checks,failures=failed,actual_grid=len(small['rows']),extended_grid=len(big['rows']),
         peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
         project_control_counted_bytes=helper.PUBLIC_BYTES+len(mf)+len(body),
         opens=dict(helper.READS),argv=sys.argv,real_body_opens=0,old_answer_opens=0,effect_runs=0)
with (H/'c60_replay_result.json').open('x') as f:
    json.dump(res,f,ensure_ascii=False,indent=2)
print(json.dumps({k:res[k] for k in ('status','pid','exit','failures','actual_grid','extended_grid','peak_rss_bytes','project_control_counted_bytes')}),flush=True)
raise SystemExit(res['exit'])
