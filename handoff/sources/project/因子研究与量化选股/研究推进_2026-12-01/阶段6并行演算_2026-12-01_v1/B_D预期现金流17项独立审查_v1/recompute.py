"""Independent source-literal ratios on accepted108 cache. No D implementation imports."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal, localcontext
from datetime import date, datetime, timezone
from collections import Counter
import bisect, calendar, csv, gzip, hashlib, json, os, resource, sys, time
import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
D=H.parent/'D_JKP预期现金流算子_v14'
BOARD=H.parents[2]
# Source literal identities and guards reviewed in pinned public source, not imported from D.
DEFS={'JKP153:dsale_dinv': 'dsale_dinv', 'JKP153:dsale_drec': 'dsale_drec', 'JKP153:dgp_dsale': 'dgp_dsale', 'JKP153:dsale_dsga': 'dsale_dsga', 'JKP-EXT251:sale_nwc': 'sale_nwc', 'JKP-EXT251:profit_cl': 'profit_cl', 'JKP153:rd5_at': 'rd5_at', 'JKP153:ocf_at': 'ocf_at', 'JKP-EXT251:ocf_cl': 'ocf_cl', 'JKP-EXT251:ocf_sale': 'ocf_sale', 'JKP153:ocf_at_chg1': 'ocf_at_chg1', 'JKP-EXT251:cfoa_ch5': 'cfoa_ch5', 'JKP-EXT251:ocf_gr1a': 'ocf_gr1a', 'JKP-EXT251:ocf_gr3a': 'ocf_gr3a', 'JKP-EXT251:fincf_at': 'fincf_at', 'JKP-EXT251:fincf_gr1a': 'fincf_gr1a', 'JKP-EXT251:fincf_gr3a': 'fincf_gr3a'}
FLOW={'gp','revenue','cor','ebit','ebitda','ebt','intexp','taxexp','rnd','sgna','depamor','ncfo','ncff'}

def load(p):return json.loads(Path(p).read_text())
def ref(p):
 p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def month(day):day=date.fromisoformat(str(day));return day.year*12+day.month-1
def iso(day):return str(day)
def decimal(v):
 if v is None:return None
 with localcontext() as ctx:ctx.prec=90;return str(Decimal(v.numerator)/Decimal(v.denominator))
class Null(Exception):
 def __init__(self,state,reason):self.state=state;self.reason=reason

def main():
 start=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2)
 before={str(p):ref(p) for p in D.iterdir() if p.is_file()}
 manifest=load(D/'delivery_manifest.json')
 for pin in manifest['files']:assert ref(pin['path'])==pin
 assert ref(D/'delivery_manifest.json')==load(D/'READY.json')['manifest']
 c=load(D/'batch_contract.json')
 assert {s['source_id'] for s in c['sources']}==DEFS.keys() and len(c['sources'])==17
 fields=['inventory','revenue','receivables','cor','gp','sgna','assetsc','liabilitiesc','ebitda','assets','rnd','ncfo','ncff']
 keys=['ticker','dimension','date','reportperiod','fiscalperiod','lastupdated','parquet_physical_ordinal','row_issue_mask']
 cache_path=Path(c['input_cache']['path']);qpath=Path(c['quality_cache']['path'])
 for name in ['input_cache','quality_cache','source_refs','public_source']:
  pin=c[name];assert ref(pin['path'])['sha256']==pin['sha256']
 input_bindings={str(Path(c[k]['path'])):ref(c[k]['path']) for k in ['input_cache','quality_cache','source_refs','public_source']}
 rows=pq.read_table(cache_path,columns=keys+fields).to_pylist()
 controls=['ticker','dimension','date','reportperiod','fiscalperiod']
 qcols=['parquet_physical_ordinal']+[z for f in fields+controls for z in [f,'domain__'+f]]
 quality_rows=pq.read_table(qpath,columns=qcols).to_pylist()
 quality={r['parquet_physical_ordinal']:r for r in quality_rows}
 refs={r['parquet_physical_ordinal']:r for r in load(c['source_refs']['path'])}
 assert len(rows)==len(quality)==len(refs)==108
 for row in rows:
  r=refs[row['parquet_physical_ordinal']]
  for k in ['ticker','dimension','date','reportperiod','fiscalperiod']:assert str(row[k])==str(r[k]),(k,r)
  assert r['security_id'] in {'SHARADAR:'+str(p) for p in c['fixed_native_ids']}
  assert r['currency_snapshot']=='USD'
 schedule=BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
 with gzip.open(schedule,'rt') as f:cal=list(csv.DictReader(f))
 days=[r['session_date'] for r in cal];closes=[datetime.fromisoformat(r['close'].replace('Z','+00:00')) for r in cal]
 def after(day):return closes[bisect.bisect_right(days,str(day))]
 def model(m):y,mo=divmod(m,12);return after(date(y,mo+1,calendar.monthrange(y,mo+1)[1]))
 clock=datetime.fromisoformat(c['decision_at']);target=month('2020-12-01')
 branch_actual={(r['source_id'],r['security_id'],r['dimension']):r for r in load(D/'branch_values.json')}
 actual={(r['source_id'],r['security_id']):r for r in load(D/'raw_values.json')}
 evidence={(r['source_id'],r['security_id']):r for r in load(D/'calculation_evidence.json')}
 branches=[];answers=[];flow_checks=[];quality_checks=[];differences=[]
 for pid in c['fixed_native_ids']:
  security='SHARADAR:'+str(pid)
  packets={}
  for dim in ['ARY','ARQ']:
   group=[r for r in rows if r['dimension']==dim and refs[r['parquet_physical_ordinal']]['security_id']==security]
   catalog={month(r['reportperiod']):str(r['reportperiod']) for r in group}
   selected={}
   for mm,report in catalog.items():
    eligible=[r for r in group if str(r['reportperiod'])==report and after(r['date'])<=clock]
    if eligible:
     latest=max(str(r['date']) for r in eligible);chosen=[r for r in eligible if str(r['date'])==latest];assert len(chosen)==1
     selected[mm]=chosen[0]
   packets[dim]=(catalog,selected)
  for sid,name in DEFS.items():
   local=[];alltimes=[];used=[]
   for dim in ['ARY','ARQ']:
    catalog,packet=packets[dim];eligible=sorted(mm for mm in catalog if mm+4<=target<=mm+18)
    value=None;state='VALID_PROJECT_DIRECT_BRANCH';reason=None;report=None;count=None;modelat=None;dependencies=[]
    if not eligible:state='MISSING_CACHE_DEPENDENCY';reason='NO_ACTIVE_REPORT'
    else:
     current=eligible[-1];report=catalog[current];count=current-min(catalog)+1;modelat=model(current+4);alltimes.append(modelat)
     def read(field,offset=0):
      mm=current-offset
      if mm not in packet:raise Null('MISSING_CACHE_DEPENDENCY','EXACT_REPORT_MONTH_ABSENT')
      window=[mm]
      if dim=='ARQ' and field in FLOW:
       window=sorted(m for m in packet if m<=mm)[-4:]
       labels=[packet[m]['fiscalperiod'] for m in window]
       fiscal=[4*int(x[:4])+int(x[-1]) for x in labels]
       fyr={((m%12+1)+3*(4-int(label[-1]))-1)%12+1 for m,label in zip(window,labels)}
       continuous=len(window)==4 and fiscal==list(range(fiscal[-1]-3,fiscal[-1]+1)) and len(fyr)==1
       if not continuous:
        for mm0 in window:
         row=packet[mm0];ordinal=row['parquet_physical_ordinal'];q=quality[ordinal]
         cell={'ordinal':ordinal,'field':field,'requested_lag':offset,'available_at':after(row['date']).isoformat(),'dimension':dim,'reportperiod':str(row['reportperiod']),'enum':q[field],'domain':q['domain__'+field]}
         dependencies.append(cell);alltimes.append(after(row['date']));quality_checks.append(cell)
        raise Null('MISSING_CACHE_DEPENDENCY','STRICT4Q_ABSENT')
      values=[]
      for mm0 in window:
       row=packet[mm0];ordinal=row['parquet_physical_ordinal'];q=quality[ordinal]
       for k in controls:assert q[k]==q['domain__'+k]==0
       enum,bits=q[field],q['domain__'+field]
       cell={'ordinal':ordinal,'field':field,'requested_lag':offset,'available_at':after(row['date']).isoformat(),'dimension':dim,'reportperiod':str(row['reportperiod']),'enum':enum,'domain':bits}
       dependencies.append(cell);alltimes.append(after(row['date']));quality_checks.append(cell)
       if enum>=4 or bits:raise Null('REJECTED_INPUT','FIELD_QUALITY_OR_DOMAIN')
       v=row[field]
       if v is None:
        if field=='gp' and dim=='ARY':raise Null('SOURCE_DEFINED_NULL','SOURCE_MISSING_GP')
        raise Null('HELD_HELPER_BRANCH' if field in {'assets','assetsc','liabilitiesc','ebit','ebitda','ebt','ncfo','ncff'} or (dim=='ARQ' and row['fiscalperiod'].endswith('Q4')) else 'SOURCE_DEFINED_NULL','SOURCE_MISSING')
       assert enum==0 and Decimal(v).is_finite();values.append(F(v))
      total=sum(values,F(0))
      if dim=='ARQ' and field in FLOW:flow_checks.append({'source_id':sid,'security_id':security,'field':field,'months':window,'sum':str(total),'ordinals':[packet[m]['parquet_physical_ordinal']for m in window]})
      if field in {'assets','revenue'} and total<0:raise Null('HELD_HELPER_BRANCH','NEGATIVE_PREPARER_ALTERNATIVE_UNBOUND')
      return total
     def flow(field,offset=0):
      if field!='gp':return read(field,offset)
      if dim=='ARY':
       try:return read('gp',offset)
       except Null as err:
        if err.reason!='SOURCE_MISSING_GP':raise
      return read('revenue',offset)-read('cor',offset)
     def divide(n,d,positive=False):
      if d==0 or (positive and d<0):raise Null('SOURCE_DEFINED_NULL','DENOMINATOR_GUARD')
      return n/d
     try:
      if name in ['dsale_dinv','dsale_drec','dgp_dsale','dsale_dsga']:
       if count<=24:raise Null('MISSING_CACHE_DEPENDENCY','COUNT_NOT_ABOVE_24')
       def expectation(field):
        current=flow(field);p12=flow(field,12);p24=flow(field,24)
        if p12+p24<=0:raise Null('SOURCE_DEFINED_NULL','CE_PRIOR_SUM_NOT_POSITIVE')
        return current/((p12+p24)/2)-1
       left,right={'dsale_dinv':('revenue','inventory'),'dsale_drec':('revenue','receivables'),'dgp_dsale':('gp','revenue'),'dsale_dsga':('revenue','sgna')}[name]
       value=expectation(left)-expectation(right)
      elif name=='sale_nwc':value=divide(read('revenue'),read('assetsc')-read('liabilitiesc'),True)
      elif name=='profit_cl':value=divide(read('ebitda'),read('liabilitiesc'))
      elif name=='rd5_at':
       if count<=48:raise Null('MISSING_CACHE_DEPENDENCY','COUNT_NOT_ABOVE_48')
       weighted=sum((F(5-i,5)*read('rnd',i*12)for i in range(5)),F(0));value=divide(weighted,read('assets'),True)
      elif name in ['ocf_at','ocf_cl','ocf_sale','fincf_at']:
       numerator=read('ncff'if name=='fincf_at'else'ncfo');den='assets'if name.endswith('_at')else'liabilitiesc'if name.endswith('_cl')else'revenue'
       value=divide(numerator,read(den),name=='ocf_at')
      elif name in ['ocf_at_chg1','cfoa_ch5']:
       lag=12 if name=='ocf_at_chg1'else 60
       if count<=lag:raise Null('MISSING_CACHE_DEPENDENCY','COUNT_NOT_ABOVE_RATIO_HORIZON')
       present=divide(read('ncfo'),read('assets'),True);past=divide(read('ncfo',lag),read('assets',lag),True);value=present-past
      elif name.startswith(('ocf_gr','fincf_gr')):
       lag=36 if '_gr3'in name else 12
       if count<=lag:raise Null('MISSING_CACHE_DEPENDENCY','COUNT_NOT_ABOVE_DELTA_HORIZON')
       field='ncff'if name.startswith('fincf')else'ncfo';value=divide(read(field)-read(field,lag),read('assets'),True)
      else:raise AssertionError(name)
     except Null as err:value=None;state,reason=err.state,err.reason
    row={'source_id':sid,'security_id':security,'dimension':dim,'reportperiod':report,'calendar_count':count,'model_available_at':modelat.isoformat() if modelat else None,'exact_rational':str(value) if value is not None else None,'state':state,'reason':reason,'dependencies':dependencies}
    got=branch_actual[sid,security,dim]
    for key in ['exact_rational','state','reportperiod','calendar_count','model_available_at']:
     if row[key]!=got[key]:differences.append({'key':[sid,security,dim],'field':key,'expected':row[key],'actual':got[key]})
    branches.append(row);local.append((row,value));used+=dependencies
   a,q=local;chosen=q if a[1] is None or (q[1] is not None and q[0]['reportperiod']>a[0]['reportperiod']) else a
   exact=chosen[1];state='VALID_PROJECT_VARIANT' if exact is not None else chosen[0]['state'];effective=max(alltimes) if alltimes else None
   if exact is not None and effective and effective>clock:exact=None;state='REJECTED_FUTURE_INPUT'
   got=actual[sid,security];ev=evidence[sid,security]
   if ev['exact_rational']!=(str(exact) if exact is not None else None):differences.append({'key':[sid,security],'field':'merged_exact'})
   assert (got['raw_value'] is None)==(exact is None)
   if exact is not None:
    with localcontext() as ctx:
     ctx.prec=100;want=Decimal(exact.numerator)/Decimal(exact.denominator);assert abs(Decimal(got['raw_value'])-want)<=max(Decimal(1),abs(want))*Decimal('1e-58')
   assert got['value_status']==state
   assert ev['merged_dimension']==chosen[0]['dimension']
   assert datetime.fromisoformat(got['latest_input_available_at'])==effective==datetime.fromisoformat(ev['effective_available_at'])
   wantdeps={(x['ordinal'],x['field'],x['requested_lag'])for x in used}
   gotdeps={(x['source_ref']['parquet_physical_ordinal'],x['requested_field'],x['requested_calendar_lag'])for x in ev['input_cells']}
   assert wantdeps==gotdeps,(sid,security,'DEPENDENCIES')
   answers.append({'source_id':sid,'security_id':security,'period':'202012','exact_rational':str(exact) if exact is not None else None,'value90':decimal(exact),'state':state,'selected_dimension':chosen[0]['dimension'],'effective_assumed_at':effective.isoformat() if effective else None,'dependency_keys':sorted(wantdeps),'match':True})
 assert len(answers)==51 and len(branches)==102
 assert not differences,differences
 after_bind={str(p):ref(p) for p in D.iterdir() if p.is_file()};assert before==after_bind
 for path,pin in input_bindings.items():assert ref(path)==pin
 def write(name,x):(H/name).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
 write('input_bindings_before.json',before);write('input_bindings_after.json',after_bind);write('cache_bindings.json',input_bindings)
 write('independent_51_answers.json',answers);write('independent_102_branches.json',branches);write('four_quarter_checks.json',flow_checks);write('quality_dependency_checks.json',quality_checks)
 result={'status':'PASS_SCOPED51_AND102_PROJECT_NUMERICS','exact_IDs':17,'merged_keys':51,'branch_keys':102,'finite_merged':sum(r['exact_rational'] is not None for r in answers),'null_merged':sum(r['exact_rational'] is None for r in answers),'finite_by_source':dict(Counter(r['source_id']for r in answers if r['exact_rational'] is not None)),'differences':differences,'D_manifest_files_verified':len(manifest['files']),'cache_reads':[dict(path=str(cache_path),rows=108,columns=keys+fields,file_bytes=cache_path.stat().st_size,reads=1),dict(path=str(qpath),rows=108,columns=qcols,file_bytes=qpath.stat().st_size,reads=1)],'ARY_ARQ_rows':sum(r['dimension'] in ['ARY','ARQ'] for r in rows),'ART_rows_used':0,'input_cache_drift':False,'original_source_table_reads':0,'external_calls':0,'effects_or_labels':0,'elapsed_seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'pid':os.getpid(),'python':sys.version,'pyarrow':pa.__version__,'exit':0}
 write('result.json',result);print(json.dumps(result,ensure_ascii=False))

if __name__=='__main__':main()
