"""Independent cache-only Fraction CE and predicate check. No D math imports/runners."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
import bisect,calendar,collections,csv,datetime as dt,gzip,hashlib,json,resource,sys
import pyarrow as pa
import pyarrow.parquet as pq
sys.path.insert(0, '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_dsale_dinv_V16独立复核_v1')
from preflight import guard
H=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_dsale_dinv_V16独立复核_v1');OUT=Path(__file__).resolve().parent;D=H.parent/'D_dsale_dinv真实有限分支_v16';B=H.parents[2];P=B/'研究推进_2026-12-01';CTL=B/'中控/新中控接手_2026-12-01'
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def month(value):return value.year*12+value.month-1

def main():
 c=read(D/'batch_contract.json');pre=guard();save('guard_before_decode.json',pre)
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 cal=B/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
 master=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv'
 notices=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/financial_nonreliance_notices.csv'
 refsfile=Path(c['source_refs']['path']);cachefile=Path(c['input_cache']['path']);qfile=Path(c['quality_cache']['path'])
 diag=Path(c['branch_coverage_selection']['diagnostic']['path']);decl=Path(c['branch_coverage_selection']['declared_search']['path'])
 old14=D.parent/'D_JKP预期现金流算子_v14/raw_values.json'
 paths=[p for p in sorted(D.iterdir())if p.is_file()]+[cachefile,qfile,refsfile,cal,master,notices,diag,decl,Path(c['public_source']['path']),old14,Path(c['reuse_boundary']['accepted_V14_receipt']['path']),Path(c['quality_acceptance']['path']),Path(c['quality_manifest']['path'])]
 paths=list(dict.fromkeys(paths));before=[bind(p)for p in paths]
 for key in ['input_cache','quality_cache','source_refs','quality_acceptance','quality_manifest','public_source']:
  assert bind(Path(c[key]['path']))['sha256']==c[key]['sha256']
 ready=read(D/'READY.json');assert bind(Path(ready['manifest']['path']))==ready['manifest']
 mf=read(D/'delivery_manifest.json');assert all(bind(Path(r['path']))==r for r in mf['files'])
 for key in ['declared_search','diagnostic']:
  pin=c['branch_coverage_selection'][key];assert bind(Path(pin['path']))==pin
 with gzip.open(cal,'rt')as f:sessions=list(csv.DictReader(f))
 days=[dt.date.fromisoformat(r['session_date'])for r in sessions];closes=[dt.datetime.fromisoformat(r['close'])for r in sessions]
 def nextclose(day):
  i=bisect.bisect_right(days,day)
  if i==len(days):raise ValueError('calendar missing nextsession')
  return closes[i]
 def model_at(reportmonth):
  y,m=divmod(reportmonth+4,12);return nextclose(dt.date(y,m+1,calendar.monthrange(y,m+1)[1]))
 def score_at(target):
  y,m=divmod(target,12);return nextclose(dt.date(y,m+1,calendar.monthrange(y,m+1)[1]))
 with master.open()as f:byid={r['security_id']:r for r in csv.DictReader(f)}
 with notices.open()as f:notice_rows=list(csv.DictReader(f))
 refs={r['parquet_physical_ordinal']:r for r in read(refsfile)}
 # First and only financial cache/quality decodes, after actual guard above.
 cols=['ticker','dimension','date','reportperiod','fiscalperiod','lastupdated','parquet_physical_ordinal','revenue','inventory']
 qt=['parquet_physical_ordinal','revenue','inventory','domain__revenue','domain__inventory']
 controls=['ticker','dimension','date','reportperiod','fiscalperiod'];qt+=controls+['domain__'+k for k in controls]
 data=pq.read_table(cachefile,columns=cols).to_pylist();qq=pq.read_table(qfile,columns=qt).to_pylist();quality={r['parquet_physical_ordinal']:r for r in qq};assert len(data)==len(qq)==108
 assert len({(r['ticker'],r['dimension'],r['date'],r['reportperiod'])for r in data})==108
 for r in data:
  ref=refs[r['parquet_physical_ordinal']]
  assert ref['ticker']==r['ticker']and ref['dimension']==r['dimension']and ref['reportperiod']==str(r['reportperiod'])
 def build(pid,clock):
  sec='SHARADAR:'+str(pid);metadata=byid[sec];local=[r for r in data if r['ticker']==metadata['ticker']and r['dimension']in ['ARY','ARQ']];branches={}
  for dim in ['ARY','ARQ']:
   src=[r for r in local if r['dimension']==dim];catalog={month(r['reportperiod']):r['reportperiod']for r in src};assert len(catalog)==len({r['reportperiod']for r in src})
   records={}
   for mm,end in catalog.items():
    eligible=[r for r in src if r['reportperiod']==end and r['date']>=end and nextclose(r['date'])<=clock]
    row=max(eligible,key=lambda r:r['date'])if eligible else None
    cells={}
    for field in ['revenue','inventory']:
     if row is None:cells[field]=dict(state='CACHE_NATIVE_FACT_NOT_AVAILABLE',value=None,refs=[]);continue
     ordinal=row['parquet_physical_ordinal'];q=quality[ordinal];ref=refs[ordinal]
     assert ref['security_id']==sec and ref['currency_snapshot']==metadata['currency']
     assert all(q[k]==0 and q['domain__'+k]==0 for k in controls)
     value=row[field];state='VALID'
     if q[field]>=4 or q['domain__'+field]:state='REJECTED_FIELD_QUALITY_OR_DOMAIN'
     elif value is None:state='SOURCE_MISSING'
     assert value is None or isinstance(value,Decimal)
     # This selected field/entity has no applicable known nonreliance notice asofclock.
     for notice in notice_rows:
      if notice['permaticker']==str(pid)and nextclose(dt.date.fromisoformat(notice['filing_date']))<=clock and row['date']<dt.date.fromisoformat(notice['filing_date']):state='REJECTED_KNOWN_NONRELIANCE'
     locator=dict(security_id=sec,field=field,ordinal=ordinal,filing_date=str(row['date']),reportperiod=str(end),dimension=dim,assumed_available_at=nextclose(row['date']).isoformat(),quality_enum=q[field],domain_bits=q['domain__'+field],source_ref=ref)
     cells[field]=dict(state=state,value=F(value)if state=='VALID'else None,refs=[locator])
    records[mm]=cells
   if dim=='ARQ':
    # Single-quarter revenue only: sum four exact adjacent fiscal-quarter indices;
    # inventory remains the current report balance. No YTDdifference or ART.
    fresh={mm:dict(cells)for mm,cells in records.items()}
    fiscal={}
    for mm,end in catalog.items():
     r=next(r for r in src if r['reportperiod']==end);y,q=r['fiscalperiod'].split('-Q');qi=int(q);fyend=((mm%12+1)+3*(4-qi)-1)%12+1;fiscal[mm]=(4*int(y)+qi,fyend)
    for mm in records:
     earlier=sorted(m for m in records if m<=mm)[-4:];index,fy=fiscal[mm]
     continuous=len(earlier)==4 and [fiscal[m][0]for m in earlier]==list(range(index-3,index+1))and all(fiscal[m][1]==fy for m in earlier)
     pieces=[records[m]['revenue']for m in earlier];used=[ref for cell in pieces for ref in cell['refs']]
     state='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT'if not continuous else next((p['state']for p in pieces if p['state']!='VALID'),'VALID')
     fresh[mm]['revenue']=dict(state=state,value=sum((p['value']for p in pieces),F(0))if state=='VALID'else None,refs=used)
    records=fresh
   branches[dim]=dict(catalog=catalog,records=records)
  return branches
 def evaluate(pid,target,emit_value=False):
  clock=score_at(target);b=build(pid,clock);out={}
  for dim in ['ARY','ARQ']:
   catalog=b[dim]['catalog'];records=b[dim]['records'];active=[mm for mm in catalog if mm+4<=target<=mm+18];used=[];reason=None;value=None;count=None;report=None;at=None
   if not active:reason='NO_ACTIVE_CACHED_REPORT_FOR_AUTHOR_4_18_WINDOW'
   else:
    mm=max(active);report=str(catalog[mm]);count=mm-min(catalog)+1;at=model_at(mm)
    if count<=24:reason='CACHE_CALENDAR_HISTORY_NOT_ABOVE_24'
    else:
     values={}
     for field in ['revenue','inventory']:
      seq=[]
      for lag in [0,12,24]:
       if mm-lag not in records:reason='CACHE_EXACT_REPORT_MONTH_ABSENT_'+str(lag);break
       cell=records[mm-lag][field];used+=cell['refs']
       if cell['state']!='VALID':reason=cell['state']+':'+field+':raw';break
       seq.append(cell['value'])
      if reason:break
      if seq[1]+seq[2]<=0:reason='SOURCE_CE_OLD_SUM_NOT_POSITIVE';break
      values[field]=seq
     if reason is None:
      if emit_value:
       a=values['revenue'];z=values['inventory'];value=2*a[0]/(a[1]+a[2])-2*z[0]/(z[1]+z[2])
      else:value=True  # finitepredicate only: no candidate factor value.
   out[dim]=dict(value=value,reason=reason,count=count,reportperiod=report,model_at=at,used=used)
  annual,quarter=out['ARY'],out['ARQ']
  if annual['value']is None:chosen='ARQ';merge='ANNUAL_NULL_TAKE_QUARTERLY'
  elif quarter['value']is not None and quarter['reportperiod']>annual['reportperiod']:chosen='ARQ';merge='FRESHER_NON_NULL_QUARTERLY'
  else:chosen='ARY';merge='ANNUAL_EQUAL_FRESHER_OR_QUARTERLY_NULL'
  times=[x['model_at']for x in out.values()if x['model_at']is not None]+[dt.datetime.fromisoformat(r['assumed_available_at'])for x in out.values()for r in x['used']]
  return out,chosen,merge,max(times)if times else None
 # Independently check the declared252-casepredicate grid without computingcandidatevalues.
 declaration=read(decl);assert declaration['candidate_months']==dict(start='201401',end='202012',clock='strictnextXNASsessioncloseaftercandidatecalendar_month_end')
 assert declaration['fixed_native_ids']==[107345,108317,108939]
 grid=[]
 for target in range(2014*12,2020*12+12):
  for pid in declaration['fixed_native_ids']:
   bb,chosen,merge,clock=evaluate(pid,target)
   grid.append(dict(security_id='SHARADAR:'+str(pid),period_id=f'{target//12:04d}{target%12+1:02d}',finite=bb[chosen]['value']is not None,chosen=chosen))
 assert len(grid)==252;hits=[g for g in grid if g['finite']];assert hits[0]['security_id']=='SHARADAR:108939'and hits[0]['period_id']=='201604'
 olddiag=read(diag);expected={(g['security_id'],g['period_id']):g['finite']for g in grid};assert len(expected)==252
 assert all(expected[(r['security_id'],r['period_id'])]==r['finite_branch_predicate']for r in olddiag['checks'])
 save('selection_grid_check.json',dict(status='PASS_ALL252_PREDICATES',declared_contract=bind(decl),grid_size=252,finite_hits=len(hits),earliest=hits[0],all_D_predicates_equal=True,full_grid=grid,factor_values_emitted_for_grid=0,selection_not_effect_sample=True))
 branches,chosen,merge,effective=evaluate(108939,2016*12+3,True);value=branches[chosen]['value'];assert isinstance(value,F)
 yearly=branches['ARY'];quarter=branches['ARQ'];assert yearly['count']==25 and quarter['reason']=='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT:revenue:raw'
 assert chosen=='ARY'and effective==dt.datetime.fromisoformat(c['decision_at'])
 # Only after deriving independent answers, compare frozen D evidence/output.
 actual=read(D/'calculation_evidence.json')[0];differences=[]
 if value!=F(actual['exact_rational']):differences.append('exact rational value')
 if chosen!=actual['merged_dimension']or merge!=actual['merge_reason']:differences.append('merge')
 if effective!=dt.datetime.fromisoformat(actual['effective_available_at']):differences.append('effective clock')
 for dim in ['ARY','ARQ']:
  own=branches[dim];other=actual['branches'][dim]
  if (own['count'],own['reportperiod'],own['reason'])!=(other['calendar_count'],other['reportperiod'],other['reason']):differences.append(dim+'branchmetadata')
 ours={(r['ordinal'],r['field'])for r in yearly['used']};theirs={(r['source_ref']['parquet_physical_ordinal'],r['requested_field'])for r in actual['branches']['ARY']['input_cells']}
 if len(ours)!=6 or ours!=theirs:differences.append('six cell ordinal/field')
 with localcontext()as ctx:
  ctx.prec=60;display=Decimal(value.numerator)/Decimal(value.denominator)
 raw=read(D/'raw_values.json')[0]
 if Decimal(raw['raw_value'])!=display:differences.append('serialized Decimal60')
 if raw['value_status']!='VALID_PROJECT_VARIANT'and raw['raw_value']is not None:differences.append('value status')
 oldvals=[r for r in read(old14)if r['source_id']=='JKP153:dsale_dinv'];assert len(oldvals)==3 and all(r['raw_value']is None for r in oldvals)
 save('old_three_NULL_preserved.json',dict(status='PASS_OLD3_NULL_UNCHANGED',old_file=bind(old14),records=[dict(security_id=r['security_id'],period_id=r['period_id'],status=r['value_status'],raw_value=None)for r in oldvals],new_case_additional_only=True))
 save('independent_answer.json',dict(status='PASS_INDEPENDENT_FRACTION'if not differences else'ISSUES',source_id='JKP153:dsale_dinv',security_id='SHARADAR:108939',period_id='201604',fraction=str(value),decimal60=str(display),selected_dimension=chosen,merge_reason=merge,effective_available_at=effective.isoformat(),branches={k:{'reportperiod':v['reportperiod'],'calendar_count':v['count'],'reason':v['reason'],'model_at':v['model_at'].isoformat()if v['model_at']else None,'finite':v['value']is not None}for k,v in branches.items()},six_ARY_input_cells=yearly['used'],source_unit='native issuer amount,USDsnapshot; ratio dimensionless; no scale/FX conversion',original_author_equivalence=False))
 save('differences.json',dict(differences=differences,count=len(differences)))
 assert not differences,differences
 after=[bind(p)for p in paths];assert before==after
 save('input_bindings.json',dict(before=before,after_equal=True,cache_and_quality_projection_columns={'facts':cols,'quality':qt},original_source_fact_or_quality_files_opened=0,production_or_D_oracle_imports=0))
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024
 save('execution_result.json',dict(status='PASS_SCOPED_FINITE_CASE_ONLY',actual_exit=0,guard_before_decode=True,cache_rows=108,quality_rows=108,facts_RG_decodes=1,quality_RG_decodes=1,grid_predicates=252,finite_cases_independently_computed=1,peak_RSS_bytes=rss,python=sys.executable,pyarrow=pa.__version__,original_source_reads=0,no_effects_or_scores=True,formal_coverage_modified=False,at_utc=dt.datetime.now(dt.timezone.utc).isoformat()))
 print(json.dumps(dict(status='PASS',fraction=str(value),six_cells=len(ours),grid=252,finite_hits=len(hits),diffs=0,guard_before_decode=True,RSS=rss),ensure_ascii=False),flush=True)
if __name__=='__main__':main()
