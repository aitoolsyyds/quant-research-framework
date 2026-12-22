"""Independent QA from trusted normalized inputs; no D43/D38 calculate/predictors calls."""
from pathlib import Path
from collections import defaultdict,Counter
from decimal import Decimal as D,localcontext
from fractions import Fraction as F
from datetime import date
import json,gzip,pickle,hashlib,sys,importlib.util,os,time,resource,bisect,traceback
import pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from oracle import ordinal,terciles,gamma_history,mi
Q=Path(__file__).resolve().parent;P=Q.parent;SRC=P/'D_REAL历史均秩研发恢复_v43';RUN=SRC/'runs/real_historical_finance_202012_v43_run1';start=time.monotonic();issues=[];ledger=[];cache={};checks=Counter()
def dump(n,x):(Q/n).write_text(json.dumps(x,indent=2,default=str,ensure_ascii=False)+'\n')
manifest=json.loads((SRC/'delivery_manifest.json').read_text());pins={x['path']:x for x in manifest['files']}
def read(path,kind='OUTPUT_OR_PUBLIC'):
 p=Path(path);key=str(p.resolve())
 if key in cache:return cache[key]
 pin=pins[key];owned=Q/'owned_outputs'/(__import__('hashlib').sha256(key.encode()).hexdigest()+p.suffix);owned.parent.mkdir(exist_ok=True);source=owned if owned.exists()else p;b=source.read_bytes();assert len(b)==pin['bytes']and hashlib.sha256(b).hexdigest()==pin['sha256'];ledger.append(dict(path=key,read_path=str(source),bytes=len(b),kind=kind));cache[key]=b
 if not owned.exists():owned.write_bytes(b)
 if sum(x['bytes']for x in ledger if x['kind']==kind)>(33554432 if kind=='PREPARED'else 67108864):raise ValueError('CATEGORY_READ_CAP')
 return b
# Register exact accepted class; importing loaders defines functions but does not instantiate readers.
s=importlib.util.spec_from_file_location('A48_D43_safe_loader',SRC/'input_loader.py');lm=importlib.util.module_from_spec(s);sys.modules[s.name]=lm;s.loader.exec_module(lm);lm.old.load_index_module()
b=(Q/'trusted_input_checkpoint.pkl.gz').read_bytes();assert hashlib.sha256(b).hexdigest()=='b922a6ef7d28dcd68ba70f17dd72cca2e24ecc15087268eb42b430283d5b395c';ledger.append(dict(path=str((Q/'trusted_input_checkpoint.pkl.gz').resolve()),bytes=len(b),kind='OWNED_PREPARED'));st=pickle.loads(gzip.decompress(b));assert st['formula_values']==0 and st['origin']=='REAL';idx=st['index'];snap=st['snapshots'];coverage=st['coverage'];targets=st['target'];assert len(targets)==len(set(targets))==2590
# No .select/.history/.carrier/.ranks/.rdcohort method is called: expected selection below.
days=idx.sessions.session_date.astype(str).tolist();closes=pd.to_datetime(idx.sessions.close_at,utc=True).tolist();notes=defaultdict(list)
for rr in idx.notices.to_dict('records'):
 i=bisect.bisect_right(days,str(rr['filing_date']));rr['_at']=closes[i]if i<len(days)else None;notes['SHARADAR:'+str(rr['permaticker'])].append(rr)
def ts(x):return None if x is None else pd.Timestamp(x)
def fail(msg,detail):issues.append(dict(issue=msg,detail=detail))

def selected(sid,m):
 c=coverage.get(sid);clock=ts(snap[m]['asof_at'])
 if not c or c['state']=='UNRESOLVED_CONTEXT':return [],'HELD_COVERAGE'
 if c['state']=='CONFIRMED_SOURCE_ABSENCE':return [],None
 candidates=[]
 for original in idx.data.get(sid,[]):
  filing=ts(original.get('source_filing_clock'))
  if filing is not None and filing>clock:continue
  r=dict(original)
  if r['status']=='valid_native_fact'and any(n['_at']is not None and n['_at']<=clock and r['filing_date']<n['filing_date']for n in notes[sid]):r.update(value=None,status='dependent_nonreliance_scope_review')
  candidates.append(r)
 unknown={r['reportperiod']for r in candidates if r['assumed_available_at']is None};groups=defaultdict(list)
 for r in candidates:
  if r['assumed_available_at']is not None and ts(r['assumed_available_at'])<=clock:groups[r['reportperiod'],r['field']].append(r)
 chosen=[]
 for key,records in groups.items():
  d=max(r['filing_date']for r in records);last=[r for r in records if r['filing_date']==d];r=dict(last[0])
  if len(last)>1:r.update(value=None,status='ambiguous_latest_vintage')
  if r['reportperiod']in unknown:r.update(value=None,status='unresolved_source_timing_no_old_fallback')
  chosen.append(r)
 for r in candidates:
  if r['reportperiod']in unknown and(r['reportperiod'],r['field'])not in groups:chosen.append(dict(r,value=None,status='unresolved_source_timing_no_old_fallback'))
 by=defaultdict(dict)
 for r in chosen:by[r['reportperiod']][r['field']]=r
 out=[]
 for report,cells in by.items():
  try:
   if mi(report)+6>m:continue
  except(ValueError,TypeError):return [],'HELD_REPORT_KEY'
  first=next(iter(cells.values()));out.append(dict(reportperiod=report,fiscalperiod=first['fiscalperiod'],cells=cells))
 return out,None

def structure(r):
 if not str(r['fiscalperiod']).endswith('-FY'):return 'HELD'
 for c in r['cells'].values():
  s=c['status']
  if c['assumed_available_at']is None or s.startswith(('rejected_control','ambiguous_latest','unresolved_source_timing')):return 'HELD'
 return 'VALID'
def carrier(sid,m):
 rows,error=selected(sid,m)
 if error:return None,'HELD'
 active=[r for r in rows if mi(r['reportperiod'])+6<=m<=mi(r['reportperiod'])+17]
 if not active:return None,'SOURCE_NULL'
 r=max(active,key=lambda r:r['reportperiod']);return r,structure(r)
def val(row,f):
 c=row['cells'].get(f)
 if c is None:return None,'HELD'
 if c['status']=='missing_source':return None,'SOURCE_NULL'
 if c['status']!='valid_native_fact':return None,'HELD'
 return D(c['value']),'VALID'
def make_ranks(m):
 pool=snap[m]['pool']['members'];ratios={};unknown=[];null=[];used=[]
 for sid in pool:
  a,sa=carrier(sid,m);b,sb=carrier(sid,m-12)
  if sa=='HELD'or sb=='HELD':unknown.append(dict(security_id=sid,reason='UNKNOWN_CARRIER'));continue
  if a is None or b is None:null.append(sid);continue
  x,sx=val(a,'revenueusd');y,sy=val(b,'revenueusd')
  if sx=='HELD'or sy=='HELD':unknown.append(dict(security_id=sid,reason='UNKNOWN_USD_REVENUE',now=[c for c in a['cells'].values()if c['field']=='revenueusd'],lag=[c for c in b['cells'].values()if c['field']=='revenueusd']));continue
  if x is None or y is None or x<=0 or y<=0:null.append(sid);continue
  ratios[sid]=F(x)/F(y)
 ranks=ordinal(ratios);return dict(pool=pool,ratios=ratios,ranks=ranks,unknown=unknown,source_NULL=null)

def rd_reference(m):
 pool=snap[m]['pool']['members'];items=[];history={};bad=[]
 for sid in pool:
  rows,error=selected(sid,m)
  if error:bad.append(dict(sid=sid,reason=error));continue
  history[sid]=rows;current=[r for r in rows if mi(r['reportperiod'])+6==m]
  if len(current)>1:bad.append(dict(sid=sid,reason='MULTIPLE_CURRENT'));continue
  if not current:continue
  row=current[0]
  if structure(row)!='VALID':bad.append(dict(sid=sid,reason='UNKNOWN_CURRENT_STRUCTURE'));continue
  a,sa=val(row,'revenue');b,sb=val(row,'rnd')
  if sa=='HELD'or sb=='HELD':bad.append(dict(sid=sid,reason='UNKNOWN_CURRENT_INTENSITY'));continue
  with localcontext()as c:c.prec=80;ratio=b/a if a is not None and b is not None and a>0 and b>0 else None
  items.append(dict(security_id=sid,reportperiod=row['reportperiod'],ratio=ratio))
 if bad:return {'error':True,'bad':bad,'items':items,'history':history,'bins':{}}
 nonempty=[r['ratio']for r in items]
 if not items:return {'error':False,'bad':[],'items':items,'history':history,'bins':{}}
 if not any(x is not None for x in nonempty):labels=[None]*len(items);edges=[]
 else:labels,edges=terciles(nonempty)
 bins={r['security_id']:label for r,label in zip(items,labels)}
 return dict(error=False,bad=[],items=items,history=history,bins=bins,edges=edges)
try:
 print('START_QA',os.getpid(),flush=True);observed=json.loads(read(RUN/'features_REAL.json'));typed=pq.read_table(pa.BufferReader(read(RUN/'features_REAL.parquet'))).to_pylist();assert len(observed)==len(typed)==5180
 key=lambda r:(r['source_id'],r['security_id'],r['period_id']);assert len(set(map(key,observed)))==5180;assert{r['security_id']for r in observed}==set(targets);obs={key(r):r for r in observed};assert all(r['origin']=='REAL'and r['original_definition_version']=='9f053398c4995651d822e90d81526d0644c6f3e5'for r in observed)
 for row in typed:
  a=obs[key(row)];assert row['raw_decimal80_text']==a['raw_value']and row['value_status']==a['value_status']and row['reason']==a['reason'];checks['typed_rows']+=1
 for r in observed:
  # D43 uses actual_publication fields, not implied AR availability.
  assert r.get('actual_published_at')is None and r.get('actual_available_at')is None;assert ts(r['latest_input_available_at'])<=ts(r['signal_available_at']);checks['clock_null_rows']+=1
 rank_summary=[];witnesses=[]
 for m in [2020*12+11-12*i for i in range(1,6)]:
  rr=make_ranks(m);assert rr['unknown'];ratio=rr['ratios'];ordered=sorted(rr['ranks'],key=rr['ranks'].get)
  assert all(ratio[a]>=ratio[b]for a,b in zip(ordered,ordered[1:]));rank_summary.append(dict(period=snap[m]['period_id'],pool=len(rr['pool']),asof=snap[m]['asof_at'],unknown=len(rr['unknown']),source_NULL=len(rr['source_NULL']),finite=len(rr['ratios']),representatives=[dict(sid=sid,ratio=str(ratio[sid]),rank=rr['ranks'][sid])for sid in ordered[:3]]));witnesses.append(dict(period=snap[m]['period_id'],witness=rr['unknown'][0]));checks['rank_unknown_cohorts']+=1;print('RANK',snap[m]['period_id'],'unknown',len(rr['unknown']),flush=True)
 rankrows=[r for r in observed if r['source_id'].endswith('MeanRankRevGrowth')];assert len(rankrows)==2590 and all(r['raw_value']is None and r['value_status']=='HELD'for r in rankrows);checks['MR_full_HELD_keys']=2590
 observed_rank_summary=json.loads(read(RUN/'cohort_summary.json'))['ranks']
 for ours,theirs in zip(rank_summary,observed_rank_summary):
  assert ours['period']==theirs['period']and ours['unknown']==theirs['states']['HELD']
 dump('rank_independent_cohort_summary.json',rank_summary);dump('rank_real_unknown_witnesses.json',witnesses)
 # Actual RD reference cohorts, reconstructed from normalized input before seeing their output rows.
 rdmap={};rdsummary=[];finite=[]
 for month in range(12):
  m=2020*12+month;ref=rd_reference(m);label=f'2020{month+1:02}';current=json.loads(read(RUN/'cohorts'/f'RD_{label}.json'));assert set(current['pool']['members'])==set(snap[m]['pool']['members']);assert ts(current['asof'])==ts(snap[m]['asof_at']);assert bool(current['error'])==ref['error'];checks['RD_full_cohort_status']+=1
  cmap={r['security_id']:r for r in current['rows']}
  if not ref['error']:
   assert set(cmap)=={i['security_id']for i in ref['items']}
   for sid,bin in ref['bins'].items():
    assert cmap[sid]['bin']==bin;checks['RD_independent_bins']+=1
   for o in [r for r in observed if r['source_id'].endswith('RDAbility')and r['raw_value']is not None and r.get('annual_cohort')==label]:
    sid=o['security_id'];assert ref['bins'][sid]==3;target=cmap[sid]['reportperiod'];rows=sorted([r for r in ref['history'][sid]if r['reportperiod']<=target],key=lambda r:int(r['fiscalperiod'][:4]));assert len({r['fiscalperiod']for r in rows})==len(rows)
    annual=[]
    rows=rows[-13:]
    for ai,a in enumerate(rows):
     fields={f:val(a,f)for f in ['revenue','revenueusd','rnd']};assert all(state!='HELD'for f,(v,state)in fields.items()if(f=='revenueusd'and ai>=max(0,len(rows)-9))or(f!='revenueusd'and ai<len(rows)-1));annual.append(dict(year=int(a['fiscalperiod'][:4]),**{f:v for f,(v,s)in fields.items()}))
    answer,gammas=gamma_history(annual);assert answer is not None;actual=D(o['raw_value']);error=abs(answer-actual);assert error<=D('1e-10')+D('1e-8')*abs(answer);finite.append(dict(sid=sid,cohort=label,answer=str(answer),actual=str(actual),absolute_error=str(error),gammas=gammas));checks['RD_independent_OLS_values']+=1
  rdsummary.append(dict(period=label,pool=len(snap[m]['pool']['members']),error=ref['error'],unknown_witness=ref['bad'][:1],current_annual=len(ref['items']),top_count=sum(v==3 for v in ref['bins'].values())));rdmap[m]={'bins':ref['bins'],'error':ref['error']};print('RD',label,'error',ref['error'],'checkedfinite',len(finite),flush=True)
 assert len(finite)==24
 dump('RD_independent_reference_summary.json',rdsummary);dump('RD_Decimal110_OLS_answers.json',finite)
 counts={sid:dict(Counter(r['value_status']for r in observed if r['source_id']==sid))for sid in{r['source_id']for r in observed}};assert sorted(counts.values(),key=lambda x:len(x))[0]=={'HELD':2590};assert next(v for k,v in counts.items()if k.endswith('RDAbility'))=={'HELD':2138,'SOURCE_NULL':428,'FINITE':24}
 result=dict(status='PASS_LIMITED_REAL_INDEPENDENT_QA_PENDING_RAW_SAMPLE',PID=os.getpid(),checks=dict(checks),counts=counts,rank_witness_cohorts=5,finite_RD_independent_OLS=24,prepared_original_source_bytes=7357251,owned_checkpoint_read_bytes=len(b),current_output_read_bytes=sum(x['bytes']for x in ledger if x['kind']=='OUTPUT_OR_PUBLIC'),RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,seconds=time.monotonic()-start,D43_D38_calculate_calls=0,original_raw_source_reads=0,effects=0,issues=issues)
 dump('read_ledger.json',ledger);dump('result.json',result);print(json.dumps(result,default=str),flush=True)
except BaseException as e:
 dump('read_ledger.json',ledger);dump('FAILED_RETAINED.json',dict(error=repr(e),traceback=traceback.format_exc(),PID=os.getpid(),checks=dict(checks),issues=issues));raise
