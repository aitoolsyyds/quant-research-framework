"""Exact frozen complete-pool guards over REAL full monthly qualification; no partial qcut."""
from pathlib import Path
from types import SimpleNamespace
from datetime import datetime
import json,gzip,hashlib,ast,sys,collections
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;NUM=BASE.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';SCOPE=BASE/'other4_monthly_preparation_v1';CONTEXT='REAL_MONTHLY4_D53_STRICT_COMPLETE_TARGET_POOL_STATE_V1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(p):return json.loads(p.read_bytes())
def save(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,separators=(',',':'),allow_nan=False);f.write('\n')
 return pin(p)
def bind_guards():
 d53=NUM/'D_月龄缺观测时钟修复_v53/adapter.py';tree=ast.parse(d53.read_text());fn=next(x for x in tree.body if isinstance(x,ast.FunctionDef) and x.name=='_age_rows');complete=next(x for x in fn.body if isinstance(x,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='complete' for t in x.targets));complete_code=compile(ast.fix_missing_locations(ast.Module(body=[complete],type_ignores=[])),str(d53)+':complete_pool_predicate_only','exec')
 d39=NUM/'D_原生月龄与尾部Beta三项共享上下文_v39/component.py';raw=d39.read_text();tree=ast.parse(raw);ifs=[x for x in ast.walk(tree) if isinstance(x,ast.If) and "pool.get('complete')" in ast.get_source_segment(raw,x.test)];assert len(ifs)==1;age_code=compile(ast.fix_missing_locations(ast.Module(body=[ifs[0]],type_ignores=[])),str(d39)+':complete_target_pool_guard_only','exec')
 c47=NUM/'C_REAL动态截面34接入_v47/runtime.py';tree=ast.parse(c47.read_text());pool=next(x for x in ast.walk(tree) if isinstance(x,ast.FunctionDef) and x.name=='pool');env={};exec(compile(ast.fix_missing_locations(ast.Module(body=[pool],type_ignores=[])),str(c47)+':real_pool_guard_only','exec'),env)
 def guards(members,unknown,clock,known=None):
  at=clock if known is None else known;p=dict(members=members,expected_members=members,unknown_candidates=unknown,known_at=at,bound=True);notes=[];ctx=SimpleNamespace(cal=[dict(input_ready_at=clock)],dto={'pools':[p]},clock=datetime.fromisoformat,mark=notes.append);env['pool'](ctx,0);local=dict(members=members,pool=p,clock=datetime.fromisoformat,monthly=ctx,t=0);exec(complete_code,local);p['complete']=local['complete'];local=dict(pool=p,poolclock=datetime.fromisoformat(at),clock=datetime.fromisoformat(clock),pool_error=None);exec(age_code,local);return notes,local['pool_error'],p['complete']
 return guards
phase,task=sys.argv[1:];assert task=='monthly4.full2010-2025';release=doc(HERE/'RELEASE.json')
for r in release['pins']:assert pin(Path(r['path']))==r
scope=doc(SCOPE/'SCOPE_READY.json');sources=doc(SCOPE/'SOURCES.json')['records'];samples=doc(SCOPE/'PRESPECIFIED_SAMPLES.json');assert len(sources)==4 and samples['sample_count']==9216
with np.load(SCOPE/'MONTHLY_QUALIFICATION.npz',allow_pickle=False) as z:native=z['native'].copy();months=z['months'].tolist();states=z['state'].copy()
assert len(native)==21052 and states.shape==(192,21052) and int((states==1).sum())*4==1958708;assert (states==2).sum(axis=1).min()>0
metadata={r['month']:r for r in scope['monthly']};by_source={s['source_id']:s for s in sources};planref=pin(SCOPE/'PRESPECIFIED_SAMPLES.json')
if phase=='expected':
 values=[]
 for sample in samples['samples']:
  month,n,sid,component=sample['key'];i=months.index(month);j=int(np.flatnonzero(native==n)[0]);assert states[i,j]==1 and int((states[i]==2).sum())==metadata[month]['unknown_reference_candidates']>0;assert component==by_source[sid]['emitted_components'][0];values.append(dict(key=sample['key'],state='HELD',value=None,reason='UNRESOLVED_COMPLETE_REFERENCE_CONTEXT',signal_available_at=metadata[month]['qualification_node']['asof_at']))
 save(HERE/'EXPECTED_READY.json',dict(status='INDEPENDENT_LITERAL9216_STATE_CASES_FOR_FROZEN_D53_PRIORITY',values=values,samples=planref,finite_arithmetic_cases=0,production_results_opened=False,scope=pin(SCOPE/'SCOPE_READY.json'),context_version=CONTEXT,efficacy_authorized=False,effects=False));print('9216 independent state cases prepared before production')
elif phase=='compute':
 e=doc(HERE/'native'/task/'expected.exit.json');assert e['native_exit']==0 and e['reason'] is None;guards=bind_guards();tests=[]
 for unknown in [[],['SHARADAR:999']]:
  notes,why,complete=guards(['SHARADAR:1'],unknown,'2020-02-03T21:00:01+00:00');assert bool(notes)==bool(unknown) and (why is not None)==bool(unknown) and complete==(not bool(unknown));tests.append(dict(unknown=bool(unknown),monthly_guard_held=bool(notes),agefam_guard_held=why))
 out=HERE/'output';out.mkdir();parts=[];nodeproofs={};total=0
 for i,month in enumerate(months):
  row=states[i];eligible=[f'SHARADAR:{int(n)}' for n in native[row==1]];unknown=[f'SHARADAR:{int(n)}' for n in native[row==2]];node=metadata[month]['qualification_node'];notes,why,complete=guards(eligible,unknown,node['asof_at']);assert notes and why=='HELD_TARGET_POOL_CONTEXT' and not complete
  census=dict(eligible=len(eligible),unknown=len(unknown),excluded=int((row==0).sum()),candidate_axis=21052);assert sum(census[k] for k in ['eligible','unknown','excluded'])==21052;proof=dict(qualification_array=str(SCOPE/'MONTHLY_QUALIFICATION.npz'),row=i,node=node,census=census,state_row_sha256=hashlib.sha256(row.tobytes()).hexdigest(),monthly_guard=notes,agefam_guard=why,complete=False,context_version=CONTEXT);nodeproofs[month]=proof
  records=[]
  for n in sorted(map(int,native[row==1])):
   for sid,s in sorted(by_source.items()):
    component=s['emitted_components'][0];records.append(dict(period=month,native=n,source_id=sid,component=component,source_version=s['source_version'],project_version=s['project_version'],parameters=s['parameters'],context_version=CONTEXT,raw_kind=s['raw_kind_contract'],state='HELD',value=None,raw=None,reason=why if sid.endswith(('FirmAge','FirmAgeMom')) else notes[0],qualification_model_at=node['known_at_model'],signal_available_at=node['asof_at'],latest_input_available_at=node['known_at_model'],actual_published_at=None,actual_available_at=None,reference_census=census,node_proof=month,origin='REAL',computation_path='FROZEN_COMPLETE_POOL_PRECONDITION_HOLD',qcut_calls=0,factor_formula_calls=0,efficacy_authorized=False,effects=False))
  data=b''.join((json.dumps(r,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode() for r in records);p=out/(month+'.jsonl.gz');p.write_bytes(gzip.compress(data,mtime=0));parts.append(dict(month=month,keys=len(records),pin=pin(p)));total+=len(records)
 save(out/'NODE_PROOFS.json',dict(months=nodeproofs,qualification=pin(SCOPE/'MONTHLY_QUALIFICATION.npz'),effects=False));assert total==1958708;save(out/'RESULT_READY.json',dict(status='REAL_D53_CONTEXT_STATE_OUTPUT_COMPUTED_PENDING_CHECK',context_version=CONTEXT,keys=total,months=192,parts=parts,node_proofs=pin(out/'NODE_PROOFS.json'),guard_tests=tests,independent_expected=pin(HERE/'EXPECTED_READY.json'),finite_arithmetic_cases=0,formula_calls=0,qcut_calls=0,efficacy_authorized=False,effects=False));print(total)
elif phase=='check':
 e=doc(HERE/'native'/task/'compute.exit.json');assert e['native_exit']==0 and e['reason'] is None;made=doc(HERE/'output/RESULT_READY.json');gold=doc(HERE/'EXPECTED_READY.json');assert made['independent_expected']==pin(HERE/'EXPECTED_READY.json');expected={tuple(r['key']):r for r in gold['values']};seen_samples=set();count=0;per_source=collections.Counter();proofs=doc(HERE/'output/NODE_PROOFS.json');assert made['node_proofs']==pin(HERE/'output/NODE_PROOFS.json')
 for part in made['parts']:
  month=part['month'];i=months.index(month);q=states[i];ids=set(map(int,native[q==1]));assert part['keys']==len(ids)*4;ref=part['pin'];assert pin(Path(ref['path']))==ref;seen=set();pr=proofs['months'][month];assert pr['census']['unknown']==int((q==2).sum())>0 and pr['state_row_sha256']==hashlib.sha256(q.tobytes()).hexdigest()
  for line in gzip.decompress(Path(ref['path']).read_bytes()).splitlines():
   r=json.loads(line);key=(r['period'],r['native'],r['source_id'],r['component']);s=by_source[r['source_id']];assert r['native'] in ids and r['period']==month and r['component']==s['emitted_components'][0] and key not in seen;seen.add(key);assert all(r[k]==s[k] for k in ['source_version','project_version','parameters']);assert r['state']=='HELD' and r['raw'] is r['value'] is None and r['origin']=='REAL' and r['context_version']==CONTEXT;assert r['qcut_calls']==r['factor_formula_calls']==0 and not r['efficacy_authorized'];assert r['actual_published_at'] is r['actual_available_at'] is None;assert r['latest_input_available_at']==r['qualification_model_at']==metadata[month]['qualification_node']['known_at_model'];assert r['signal_available_at']==metadata[month]['qualification_node']['asof_at'];assert r['reference_census']==pr['census'];per_source[r['source_id']]+=1
   if key in expected:assert r['state']==expected[key]['state'] and r['value'] is expected[key]['value'] is None and r['signal_available_at']==expected[key]['signal_available_at'];seen_samples.add(key)
  assert len(seen)==part['keys'];count+=len(seen)
 assert count==1958708 and len(seen_samples)==len(expected)==9216 and set(per_source.values())=={489677};save(HERE/'CHECK_RECEIPT.json',dict(status='PASSED_FULL_KEYS_SOURCE_STATE_CLOCK_AND9216_PREDECLARED_HELD_CASES',keys=count,months=192,samples=9216,per_source=per_source,finite_arithmetic_cases=0,context_version=CONTEXT,all_keys_independent_arithmetic=False,whole_scope_finite_formula_validation=False,formula_calls=0,qcut_calls=0,efficacy_authorized=False,effects=False));print(count)
else:raise ValueError(phase)
