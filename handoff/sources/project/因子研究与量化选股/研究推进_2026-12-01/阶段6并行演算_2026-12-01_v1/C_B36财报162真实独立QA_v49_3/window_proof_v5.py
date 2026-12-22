"""Postrun independent window/NULL evidence from C-owned checkpoints only."""
from pathlib import Path
from collections import defaultdict,Counter
from fractions import Fraction as F
from datetime import date,datetime
import json,io,re,os,resource,hashlib
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;out=H/'window_proof_v5';out.mkdir(exist_ok=False);reads=[]
def own(p):
 b=p.read_bytes();reads.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),class_name='OWN_C_CHECKPOINT_ONLY'));return b
def mon(s):d=date.fromisoformat(str(s));return d.year*12+d.month-1
def label(n):return f'{n//12:04}-{n%12+1:02}'
ctx=json.loads(own(H/'run1/input_checkpoint/input_contexts.json'));selected={};catalog=defaultdict(dict)
for c in ctx:
 for a in c['facts']+c['unclocked_candidates']:selected[c['security_id'],a['dimension'],a['reportperiod'],a['field']]=a
for p in sorted((H/'run1/input_checkpoint').glob('*_facts.parquet')):
 t=pq.read_table(pa.BufferReader(own(p)),columns=['native_security_id','dimension','reportperiod','fiscalperiod'],use_threads=False)
 for r in t.to_pylist():catalog['SHARADAR:'+str(r['native_security_id'])][r['dimension'],str(r['reportperiod'])]=r['fiscalperiod']
specs={};C=H.parent/'C_B36财报162独立QA准备_v49/owned_public'
for n in ['D_财报155上下文缺失与合并修复_v31__specs.json','D_有符号角色七项共享上下文_v32__specs.json']:specs.update(json.loads(own(C/n))['records'])
deps=json.loads(own(H/'membership_audit_v3/dependencies_checkpoint.json'));rows=[]
for p in sorted((H/'state_census_v2/checkpoint').glob('source_*.json')):rows+=json.loads(own(p))
def q(a):
 if a is None:return 'CACHE_GAP'
 if a['assumed_available_at']is None:return 'HELD_CLOCK'
 if 'nonreliance'in a['status'].lower():return 'REJECTED_NONRELIANCE'
 if a.get('source_quality_state')=='SOURCE_NULL'and a['value']is None:return 'SOURCE_NULL'
 return 'VALID'if a['value']is not None and a['status']=='valid_native_fact'and a.get('source_quality_state')=='VALID'else'HELD_OTHER'
def v(a):return F(a['value'])if q(a)=='VALID'else None
proofs=[];unproved=[]
for r in rows:
 if r['state']!='HELD':continue
 sid=r['security_id'];reason=r['reason'];spec=specs[r['source_id']];branches=r['branch_summary'].get('branches',{});p=dict(source=r['source_id'],security=sid,reason=reason,evidence=[]);success=False
 if reason.startswith('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'):
  h=int(reason.rsplit('_',1)[1]);p['category']='calendar_history_guard'
  for dim,br in branches.items():
   if br['reason']!=reason or br.get('reportperiod')is None:continue
   rp=br['reportperiod'];ms=sorted(mon(z)for d,z in catalog[sid]if d==dim);count=mon(rp)-min(ms)+1;ev=dict(dim=dim,current_report=rp,earliest_report=label(min(ms)),calendar_positions=count,threshold_strict_gt=h,complete_report_months=[label(m)for m in ms]);p['evidence'].append(ev);success|=count<=h
 elif reason.startswith('CACHE_EXACT_REPORT_MONTH_ABSENT_')or'CACHE_EXACT_FISCAL_MONTH_LAG_ABSENT'in reason:
  h=int(reason.rsplit('_',1)[1])if reason.startswith('CACHE_EXACT_REPORT_MONTH_ABSENT_')else 36 if spec.get('style')=='growth36'else 12;p['category']='exact_report_month_gap'
  for dim,br in branches.items():
   if br.get('reportperiod')is None or br.get('state')!='HELD':continue
   m=mon(br['reportperiod']);exists=[rp for d,rp in catalog[sid]if d==dim and mon(rp)==m-h];p['evidence'].append(dict(dim=dim,current_report=br['reportperiod'],lag_calendar_months=h,required_month=label(m-h),matching_reports=exists));success|=not exists
 elif reason.startswith('CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT:'):
  field=reason.split(':')[1];p['category']='strict4Q_gap'
  for dim,br in branches.items():
   if dim!='ARQ'or br.get('reportperiod')is None or br.get('reason')!=reason:continue
   m=mon(br['reportperiod']);requested_lags={0}
   for rid in r['dependency_ids']:
    ref=deps[rid]
    if ref['field']==field and type(ref.get('requested_calendar_lag'))is int:requested_lags.add(ref['requested_calendar_lag'])
   # All anchors are actually requested by the pinned purposecontext lag interface;
   # independent catalog existence is checked below, not inferred from reason text.
   window=[];fiscal=[]
   for mm in [anchor-delta for anchor in sorted({m-lag for lag in requested_lags}) for delta in [9,6,3,0]]:
    matches=[rp for d,rp in catalog[sid]if d=='ARQ'and mon(rp)==mm];cells=[selected.get((sid,'ARQ',rp,field))for rp in matches];tags=[catalog[sid]['ARQ',rp]for rp in matches];window.append(dict(month=label(mm),reports=matches,field=field,cell_states=[q(a)for a in cells],fiscal_tags=tags));
    if len(tags)==1:
     mat=re.fullmatch(r'(\d{4})-Q([1-4])',tags[0]);fiscal.append(int(mat[1])*4+int(mat[2])-1 if mat else None)
   missing=any(len(e['reports'])!=1 or'CACHE_GAP'in e['cell_states']for e in window);badlabels=len(fiscal)!=len(window) or any(x is None for x in fiscal);p['evidence'].append(dict(window=window,requested_calendar_lags=sorted(requested_lags),missing_required_report_or_field=missing,invalid_fiscal_label=badlabels));success|=missing or badlabels
 elif reason.startswith('REJECTED_NONRELIANCE:')or'REJECTED_NONRELIANCE'in reason:
  p['category']='selected_nonreliance_tombstone'
  for rid in r['dependency_ids']:
   ref=deps[rid];a=selected.get((sid,ref['dimension'],ref['reportperiod'],ref['field']))
   if q(a)=='REJECTED_NONRELIANCE':p['evidence'].append(dict(field=ref['field'],dimension=ref['dimension'],reportperiod=ref['reportperiod'],ordinal=a['parquet_physical_ordinal'],status=a['status'],clock=a['assumed_available_at']));success=True
 elif'ZERO_DIVISION'in reason or'ZERO_DEN'in reason:
  p['category']='unbound_zero_division_preserved'
  for rid in r['dependency_ids']:
   ref=deps[rid];a=selected.get((sid,ref['dimension'],ref['reportperiod'],ref['field']))
   if v(a)==0:p['evidence'].append(dict(field=ref['field'],dimension=ref['dimension'],reportperiod=ref['reportperiod'],ordinal=a['parquet_physical_ordinal'],exact='0'));success=True
  p['proof_limit']='Required-reference zero evidence only; does not assert complete formula denominator identity for all7, held retained.'
 else:p['category']='unclassified'
 p['proved_input_condition']=success;proofs.append(p)
 if not success:unproved.append(p)
# Independent fieldcarry, no producer grid or existing calculator invoked.
def carry(sid,dim,field,mm):
 candidate=[]
 for d,rp in catalog[sid]:
  if d!=dim:continue
  a=selected.get((sid,dim,rp,field))
  if a is None:continue
  m=mon(rp)
  if dim=='ARY':start=m+6;length=12
  else:
   filed=mon(a['filing_date'])
   if filed-m>6:continue
   start=max(m+3,filed);length=3
  if start<=mm<start+length:candidate.append((rp,a))
 return max(candidate,key=lambda z:z[0])[1]if candidate else None
nullrows=[];providers=0;nullrep=[];t=2020*12+11
for r in rows:
 if r['state']!='SOURCE_NULL':continue
 provider=[]
 for rid in r['dependency_ids']:
  ref=deps[rid];a=selected.get((r['security_id'],ref['dimension'],ref['reportperiod'],ref['field']))
  if q(a)=='SOURCE_NULL':provider.append(dict(field=ref['field'],dimension=ref['dimension'],reportperiod=ref['reportperiod']))
 if provider:providers+=1
 e=dict(source=r['source_id'],security=r['security_id'],enum_state='SOURCE_NULL',formula_reason=r['reason'],provider_SOURCE_NULL_dependency=provider,semantic='Formula/model NULL enum, not automatic proof providerrawmissing')
 sid=r['security_id'];source=r['source_id']
 if source in ['OSAP:2026.10:GPlag_q','OSAP:2026.10:OperProfRDLagAT_q','OSAP:2026.10:CapTurnover_q']:
  a=carry(sid,'ARQ','assets',t-3);e['independent_lag3_assets']=dict(model_month=label(t-3),present=a is not None,quality=q(a),value=str(v(a))if v(a)is not None else None);e['representative_condition_verified']=a is None or v(a)==0;nullrep.append(e)
 if source=='OSAP:2026.10:rd_sale':
  a=carry(sid,'ARY','rnd',t-12);b=carry(sid,'ARY','revenue',t-12);e['independent_rd_sale_lag12']=dict(rnd=str(v(a)),revenue=str(v(b)),rnd_state=q(a),revenue_state=q(b));e['representative_condition_verified']=v(a)==0 and v(b)is not None and v(b)!=0;nullrep.append(e)
 if source=='OSAP:2026.10:sgr':
  a=carry(sid,'ARY','revenue',t-12);e['independent_sgr_lag12_den']=str(v(a));e['representative_condition_verified']=v(a)==0;nullrep.append(e)
 nullrows.append(e)
result=dict(status='COMPLETE_OWN_CHECKPOINT_WINDOW_PROOFS'if not unproved else'ISSUES_UNPROVED_WINDOWS',PID=os.getpid(),actualexit=0 if not unproved else 2,held_keys=len(proofs),held_category_counts=dict(Counter(p['category']for p in proofs)),proved_condition_count=sum(p['proved_input_condition']for p in proofs),unproved=unproved,formula_NULL_keys=len(nullrows),providerNULL_dependency_among_formulaNULL_keys=providers,formula_null_representatives=len(nullrep),formula_null_representative_verified=sum(e['representative_condition_verified']for e in nullrep),own_read_bytes=sum(r['bytes']for r in reads),original_input124_reopens=0,producer_comparison_reopens=0,RSS_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,limits='Inputconditions/windowexistence proof for cacheguards/nonreliance; zero7 only requiredzero refs. NULL representativebranches only, not all162math reimplementation.')
(out/'held_proofs.json').write_text(json.dumps(proofs,ensure_ascii=False,indent=2)+'\n');(out/'NULL_semantics.json').write_text(json.dumps(nullrows,ensure_ascii=False,indent=2)+'\n');(out/'own_read_ledger.json').write_text(json.dumps(reads,ensure_ascii=False,indent=2)+'\n');(out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))

if unproved:raise SystemExit(2)
