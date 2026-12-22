from pathlib import Path
from decimal import Decimal as D
from datetime import datetime
from collections import Counter,defaultdict
import json,hashlib,sys,os,io,importlib.util,time,resource,traceback,copy
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent;N=H.parent;A=N/'A_REAL财报162共享输入_v45';V=A/'run_shared_v3';checks=Counter();issues=[];reads=[];start=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2)
def ck(ok,k,d=None):
 checks[k]+=1
 if not ok:issues.append({'check':k,'detail':d})
def put(n,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n').encode();assert sum(p.stat().st_size for p in H.rglob('*')if p.is_file())+len(b)<32*2**20;(H/n).write_bytes(b)
def small(p,kind='metadata'):
 b=Path(p).read_bytes();reads.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'kind':kind});return b
def classify(v,p,d,control,native,bits):
 if not control:return'HELD_CONTROL_QUALITY'
 if not native:return'HELD_NATIVE_IDENTITY'
 if bits&768:return'HELD_FISCAL_OR_DATE_CONTEXT'
 if d:return'HELD_DOMAIN_QUALITY'
 if p>=4:return'HELD_PARSE_QUALITY'
 if p in[1,2,3]:return'SOURCE_NULL'if v is None else'HELD_NULL_CONTRADICTION'
 return'VALID'if v is not None else'HELD_UNEXPLAINED_NULL'
class Counted(io.RawIOBase):
 def __init__(self,p):self.p=Path(p);self.f=self.p.open('rb',buffering=0)
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,a,b=0):return self.f.seek(a,b)
 def read(self,n=-1):
  off=self.tell();assert n>=0 and sum(r['bytes']for r in reads if r['kind']=='G5_sample_column_chunks')+n<=32*2**20,'G5_SAMPLE_BUDGET_BEFORE_READ';b=self.f.read(n);reads.append({'path':str(self.p),'offset':off,'bytes':len(b),'kind':'G5_sample_column_chunks'});return b
 def readinto(self,b):v=self.read(len(b));b[:len(v)]=v;return len(v)
 def close(self):self.f.close();super().close()

def main():
 mb=small(V/'delivery_manifest.json');manifest=json.loads(mb);ck(hashlib.sha256(mb).hexdigest()=='9fe15adf5630ee065b5cab4a92d7a3924c3f75c967bef00cc9019db2366389b6','A45_manifest_binding');statpins=[]
 for e in manifest['files']:
  p=Path(e['path']);st=p.stat();ck(st.st_size==e['bytes'],'267_member_sizes',str(p));statpins.append((p,st.st_size,st.st_mtime_ns))
 # Imports statically reviewed: PreparedReader imports public helpers only, no default raw reader.
 source=small(V/'prepared_reader.py').decode();ck('class PreparedReader:'in source and 'NativeFinancialReader('not in source,'reader_static_no_default_source_reader')
 s=importlib.util.spec_from_file_location('B35_prepared_reader',V/'prepared_reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);saved=sys.path[:];r=m.PreparedReader();ck(sys.path==saved,'actual_import_sys_path_restored');reads.extend({**x,'kind':'prepared_reader_small_files'}for x in r.reads);r.reads.clear()
 rows=r.facts.to_pylist();fields=r.manifest['fields'];q=r.quality;ck(len(rows)==219 and len(fields)==30 and len(q)==219,'219_30_shape');ck(len({x['parquet_physical_ordinal']for x in rows})==219,'219_unique_ordinals');qc=Counter();examples=[]
 for f in fields:ck(str(r.facts.schema.field(f).type)=='decimal256(76, 18)','decimal256_schema',f);c=r.cards[f];ck(c['normalized_unit']=='currency'and c['consumer_scale_power10']==0 and c['currency_basis']=='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED','unit_no_USD_or_double_scale',f)
 for row in rows:
  qual=q[row['parquet_physical_ordinal']];native=row['native_security_id']==r.manifest['targets'][row['ticker']]and row['native_key_state']=='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME';control=all(qual[f]==qual['domain__'+f]==0 for f in['ticker','dimension','date','reportperiod','fiscalperiod']);ck(native,'native_direct_class',row['parquet_physical_ordinal']);ck(row['dimension']in['ARY','ARQ'],'AR_only',row['parquet_physical_ordinal'])
  for f in fields:
   v=row[f];expected=classify(v,qual[f],qual['domain__'+f],control,native,row['row_issue_mask']);got=r.classify(v,qual[f],qual['domain__'+f],control_ok=control,native_ok=native,context_bits=row['row_issue_mask']);ck(got==expected,'6570_quality_cells',(row['parquet_physical_ordinal'],f));ck(v is None or type(v)is D,'6570_exact_decimal_or_NULL',(row['parquet_physical_ordinal'],f));qc[expected]+=1
 # Independent artificial selector outcomes, new values/cases, no factor runs.
 base=dict(security_id='ARTIFICIAL:B35',ticker='ARTIFICIAL',dimension='ARY',reportperiod='2018-12-31',field='cashneq',decision_at='2021-01-04T21:00:00Z',available_at='2019-03-04T21:00:00Z',filing_date='2019-03-01',value='23.123456789123456789',status='valid_native_fact');bad=dict(base,available_at='2020-03-03T21:00:00Z',filing_date='2020-03-02',value=None,status='HELD_DOMAIN_QUALITY');z=r.k.select_vintages([base,bad]);ck(len(z)==1 and z[0]['value']is None and z[0]['status']=='HELD_DOMAIN_QUALITY','latest_bad_no_old_good_fallback');future=dict(bad,available_at='2022-03-03T21:00:00Z');ck(r.k.select_vintages([base,future])[0]['value']==base['value'],'future_revision_not_backfill')
 h=[dict(security_id='ARTIFICIAL:B35',currency='USD',dimension='ARQ',reportperiod=d,fiscalperiod=f)for d,f in [('2018-12-31','2018-Q4'),('2019-03-31','2019-Q1'),('2019-06-30','2019-Q2'),('2019-09-30','2019-Q3')]];ck(r.k.validate_history(h,'ARQ',4)==(True,''),'strict_four_Q_valid');wrong=copy.deepcopy(h);wrong[1]['fiscalperiod']='2018-Q4';ck(not r.k.validate_history(wrong,'ARQ',4)[0],'strict_four_Q_gap_or_duplicate_reject');ck(not r.k.validate_history(h[:3],'ARQ',4)[0],'strict_four_Q_three_not_four');wrong=copy.deepcopy(h);wrong[0]['dimension']='ARY';ck(not r.k.validate_history(wrong,'ARQ',4)[0],'quarter_no_annual_substitution')
 for v,p,d,exp in[(D(0),0,0,'VALID'),(D('-2.000000000000000001'),0,0,'VALID'),(None,1,0,'SOURCE_NULL'),(D(9),1,0,'HELD_NULL_CONTRADICTION'),(None,0,0,'HELD_UNEXPLAINED_NULL')]:ck(r.classify(v,p,d)==exp,'independent_quality_boundary',exp)
 # Current reader identity/unit/clock constraints on local prepared inputs only.
 for native in r.manifest['targets'].values():
  for dim in['ARY','ARQ']:
   z=r.history(security_id='SHARADAR:'+str(native),dimension=dim,fields=fields,decision_at='2021-01-04T21:00:00Z',required_periods=2 if dim=='ARY'else 4)
   for a in z['facts']+z['unclocked_candidates']:
    ck(a['published_at']is None and a['available_at']is None,'actual_time_NULL',native);ck(a['assumed_available_at']is None or datetime.fromisoformat(a['assumed_available_at'])<=datetime.fromisoformat('2021-01-04T21:00:00+00:00'),'modeled_clock_asof',native)
 for clock,which in[('2018-03-01T22:00:00Z','original'),('2019-05-07T22:00:00Z','nonreliance'),('2019-06-10T22:00:00Z','corrected')]:
  z=r.history(security_id='SHARADAR:165518',dimension='ARY',fields=['assets'],decision_at=clock);a=next(a for a in z['facts']if a['reportperiod']=='2017-12-30');ok=a['value']is None and a['status']=='known_dependent_asset_nonreliance'if which=='nonreliance'else a['value']==str(r.overlay[which+'_assets']);ck(ok,'KHC_'+which);examples.append({'case':which,'value':a['value'],'status':a['status'],'modeled_clock':a['assumed_available_at']})
 req=json.loads(small(A/'requests162_targets5.json'));requests=req['requests'];ck(len(requests)==810 and len({x['source_id']for x in requests})==162,'810_requests_162_sources');ck(len({(x['source_id'],x['security_id'])for x in requests})==810,'810_unique_request_keys')
 for x in requests:ck(x['security_id']in{'SHARADAR:'+str(i)for i in r.manifest['targets'].values()}and set(x['required_fields'])<=set(fields),'request_target_field_scope',x['source_id'])
 # Select exactly one representative per target; KHC source record includes2017 nonreliance period.
 selected=[]
 for native in r.manifest['targets'].values():
  arr=[x for x in rows if x['native_security_id']==native];dim='ARQ'if native in[107345,108939]else'ARY';c=[x for x in arr if x['dimension']==dim]or arr
  if native==165518:c=[x for x in c if str(x['reportperiod'])[:10]=='2017-12-30']or c
  selected.append(max(c,key=lambda x:(str(x['reportperiod']),str(x['date']))))
 exact=json.loads(small(A/'exact_fact_quality_plan.json'));src={};budget=0;footer_bytes=0
 for row in selected:
  o=row['parquet_physical_ordinal'];part=r.locators[o]['part_id']
  for kind in['facts','quality']:
   e=next(e for e in exact['readset']if e['part_id']==part and e['kind']==kind);rg=next(int(k)for k,vs in e['selected_ordinals_by_RG'].items()if o in vs);k=(part,kind,rg)
   if k not in src:src[k]={'entry':e,'row_group':rg,'ordinals':[]};budget+=next(x['compressed_bytes']for x in e['row_group_plan']if x['row_group']==rg);footer_bytes+=Path(e['footer_cache']).stat().st_size
   src[k]['ordinals'].append(o)
 plan={'status':'BUDGET_CLOSED'if budget<=32*2**20 else'EXCEEDS_BUDGET_NO_G5_READ','G5_column_bytes_estimate':budget,'cap':32*2**20,'footer_bytes':footer_bytes,'selected':[{'native':x['native_security_id'],'dimension':x['dimension'],'reportperiod':str(x['reportperiod']),'ordinal':x['parquet_physical_ordinal']}for x in selected],'readset':list(src.values())};put('sample_read_plan.json',plan)
 if budget>32*2**20:raise RuntimeError('SAMPLE_SOURCE_BUDGET_EXCEEDED_NO_G5_READ')
 kept={};read_rgs=set()
 for k,t in src.items():
  e=t['entry'];path=Path(e['path']);ref=e['committed_reference'];ck((path.stat().st_size,path.stat().st_mtime_ns)==(ref['bytes'],ref['mtime_ns']),'G5_source_stat_before',str(path));meta=pq.ParquetFile(pa.BufferReader(small(e['footer_cache'],'cached_footer'))).metadata
  with Counted(path)as raw:
   pf=pq.ParquetFile(pa.PythonFile(raw,mode='r'),metadata=meta,pre_buffer=False);assert k not in read_rgs;read_rgs.add(k);table=pf.read_row_group(t['row_group'],columns=e['columns'],use_threads=False);table=table.filter(pc.is_in(table['parquet_physical_ordinal'],value_set=pa.array(t['ordinals'],type=pa.int64())))
  for a in table.to_pylist():kept[e['kind'],a['parquet_physical_ordinal']]=a
  ck((path.stat().st_size,path.stat().st_mtime_ns)==(ref['bytes'],ref['mtime_ns']),'G5_source_stat_after',str(path))
  del table
 sample=[]
 for row in selected:
  o=row['parquet_physical_ordinal'];a=kept['facts',o];qual=kept['quality',o]
  for f in fields:ck(a[f]==row[f],'150_original_exact_Decimal_cells',(o,f));ck(qual[f]==q[o][f]and qual['domain__'+f]==q[o]['domain__'+f],'150_original_quality_pairs',(o,f))
  for f in['ticker','dimension','date','reportperiod','fiscalperiod','parquet_physical_ordinal','source_row_group','source_row_offset','native_security_id','native_key_state','row_issue_mask']:ck(a[f]==row[f],'source_control_locator', (o,f))
  sample.append({'ordinal':o,'native':row['native_security_id'],'dimension':row['dimension'],'fields':{f:str(a[f])if a[f]is not None else None for f in fields},'parse':{f:qual[f]for f in fields},'domain':{f:qual['domain__'+f]for f in fields}})
 put('source_sample_checkpoint.json',sample);put('KHC_boundaries.json',examples)
 for p,s,m in statpins:ck((p.stat().st_size,p.stat().st_mtime_ns)==(s,m),'final267_stat_binding',str(p))
 prep=sum(x['bytes']for x in reads if x['kind']=='prepared_reader_small_files');meta=sum(x['bytes']for x in reads if x['kind']in['metadata','cached_footer']);assert prep+meta<32*2**20,'PREPARED_METADATA32';return {'prepared_rows':219,'decimal_fields':30,'QC_cells':6570,'quality_counts':qc,'targets':r.manifest['targets'],'request_keys':810,'source_ids':162,'source_sample_rows':len(selected),'source_sample_Decimal_cells':150,'source_sample_quality_pairs':150,'source_RG_reads':len(read_rgs),'actual_source_column_bytes':sum(x['bytes']for x in reads if x['kind']=='G5_sample_column_chunks'),'estimated_source_column_bytes':budget,'prepared_bytes':prep,'metadata_and_footer_bytes':meta,'G5_full_file_hashes':0,'raw_string_reads':0,'factor_runs':0,'currency_scope':'native reporting currency not historical row certified; no FX or issuer-to-class ME allocation','KHC3_boundaries':examples}
if __name__=='__main__':
 detail={}
 try:detail=main()
 except Exception as e:issues.append({'exception':str(e),'traceback':traceback.format_exc()})
 out={'status':'PASS_INPUT_ONLY_WAIT_CONTROLLER'if not issues else'ISSUES_NO_AUTO_SOURCE_REREAD','PID':os.getpid(),'actual_exit':0 if not issues else 1,'seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'checks':checks,'findings':issues,'detail':detail,'read_ledger':reads,'threads2':True,'python':sys.version,'Arrow':pa.__version__};put('result.json',out);print(json.dumps({k:out[k]for k in['status','PID','actual_exit','seconds','peak_RSS_bytes','detail']},ensure_ascii=False,default=str));print('findings',len(issues));sys.exit(out['actual_exit'])
