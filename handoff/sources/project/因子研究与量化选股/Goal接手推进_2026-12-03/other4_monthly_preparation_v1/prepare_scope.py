"""Reuse accepted monthly qualification; freeze four-source targets and samples only."""
from pathlib import Path
import json,hashlib,io,collections
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;BOARD=BASE.parent;PIPE=BOARD/'本地自动流水线_2026-12-03';NUM=BOARD/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';Q=PIPE/'history2_rolling_batches_v1/qualification_owned'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(p):return json.loads(p.read_bytes())
def save(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
registry=doc(Q/'READY.json');axis_ref=pin(Q/'axis.npz');assert {k:axis_ref[k] for k in ['bytes','sha256']}==registry['axis']
with np.load(io.BytesIO((Q/'axis.npz').read_bytes()),allow_pickle=False) as z:native=z['native'].copy()
assert len(native)==len(set(native.tolist()))==21052
nodeplan=PIPE/'history2_full_period_batch_v1/MONTH_NODE_PLAN.json';assert pin(nodeplan)['sha256']=='50340d5142ae8b0ab7a9349442e87d27a1b741e94ebc155b90fa85fcbf25f833';months=sorted(doc(nodeplan)['months']);assert len(months)==192
parts=sorted({registry['nodes']['DELAYED:'+month]['part'] for month in months});arrays={};pins=[]
for part in parts:
 cp=Q/part/'COMMIT.json';commit=doc(cp);npz=Q/part/'raster.npz';ref=pin(npz);assert {k:ref[k] for k in ['bytes','sha256']}==commit['raster'];pins.extend([pin(cp),ref])
 with np.load(io.BytesIO(npz.read_bytes()),allow_pickle=False) as z:
  assert z['keys'].tolist()==commit['keys']
  for month in months:
   key='DELAYED:'+month;loc=registry['nodes'][key]
   if loc['part']!=part:continue
   assert commit['keys'][loc['index']]==key;state=z['state'][loc['index']].copy();assert state.shape==(21052,) and np.isin(state,[0,1,2]).all();assert {label:int((state==code).sum()) for code,label in enumerate(['EXCLUDED','ELIGIBLE','UNKNOWN'])}==loc['census'];arrays[month]=state
states=np.stack([arrays[m] for m in months]);assert int((states==1).sum())==489677
np.savez_compressed(HERE/'MONTHLY_QUALIFICATION.npz',native=native,months=np.asarray(months),state=states)
manifest=doc(NUM/'B_剩余39指标输出角色与全历史接口盘点_v144/delivery_manifest.json');source_ref=manifest['members']['sources39.json'];assert pin(Path(source_ref['path']))==source_ref;records=doc(Path(source_ref['path']))['records'];sources=[r for r in records if r['source_id'].split(':')[-1] in {'MomRev','MomVol','FirmAge','FirmAgeMom'}];assert len(sources)==4 and {r['formal_calc_grid'] for r in sources}=={'MONTHLY_DECISION'}
samples=[];monthly=[]
for month,state in zip(months,states,strict=True):
 loc=registry['nodes']['DELAYED:'+month];node=loc['node'];ids=sorted(map(int,native[state==1]));assert len(ids)==doc(nodeplan)['months'][month]['task']['target_count'];monthly.append(dict(month=month,targets=len(ids),unknown_reference_candidates=int((state==2).sum()),qualification_node=node))
 for source in sources:
  sid=source['source_id'];component=source['emitted_components'];assert len(component)==1;comp=component[0];chosen={ids[0],ids[-1]};order=sorted(ids,key=lambda n:(hashlib.sha256(json.dumps([sid,month,n,comp],separators=(',',':')).encode()).hexdigest(),n))
  for n in order:
   if len(chosen)==12:break
   chosen.add(n)
  assert len(chosen)==12
  samples.extend(dict(key=[month,n,sid,comp],scoring_at=node['asof_at'],input_observation=node['observation'],source_version=source['source_version'],project_version=source['project_version']) for n in sorted(chosen))
assert len(samples)==len({tuple(r['key']) for r in samples})==9216
save(HERE/'SOURCES.json',dict(records=sources,source_catalog=source_ref))
save(HERE/'PRESPECIFIED_SAMPLES.json',dict(status='FOUR_MONTHLY_SOURCE_SAMPLE_KEYS_ONLY_NOT_EXPECTED_VALUES',samples=samples,sample_count=9216,per_source_per_month=12,selection='first/last qualified native;fill12 by source-month-native-component SHA256;qualification only',factor_results_opened=False,efficacy_authorized=False,effects=False))
old=NUM/'A_市场历史共享输入_v16/catalog.json';catalog=doc(old)
report=dict(status='FOUR_MONTHLY_SOURCE_FULL192_MONTH_QUALIFICATION_AND_SAMPLE_SCOPE_PREPARED_NOT_PRODUCTION',months=192,qualified_security_months=489677,planned_output_keys=1958708,sources=4,qualification=pin(HERE/'MONTHLY_QUALIFICATION.npz'),qualification_registry=pin(Q/'READY.json'),qualification_axis=axis_ref,qualification_parts=pins,monthly=monthly,source_specs=pin(HERE/'SOURCES.json'),samples=pin(HERE/'PRESPECIFIED_SAMPLES.json'),sample_count=9216,reuse_monthly_history=dict(catalog=pin(old),historical_cutoff=catalog['historical_cutoff'],fields=list(catalog['schemas']),covers_full2010_2025=False),remaining=['Bind frozen four-source calculators and independent original numeric/state oracles','Reuse A16 monthly history through2020;extend missing later history from existing accepted caches without recomputing accepted prefix','Materialize monthly volume and source-specific age/nominal-price timing;preserve unknown reference candidates','Native bounded production/check and shared formal posting'],quote_payload_opens=0,factor_values_computed=0,efficacy_authorized=False,effects=False)
save(HERE/'SCOPE_READY.json',report);print(json.dumps(dict(months=192,security_months=489677,planned_output_keys=1958708,samples=9216,quote_payload_opens=0)))
