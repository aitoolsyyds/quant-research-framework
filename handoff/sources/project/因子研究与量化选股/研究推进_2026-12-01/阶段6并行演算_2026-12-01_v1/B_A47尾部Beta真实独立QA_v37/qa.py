"""B37 independent centered OLS and three complete native-reference lower tails."""
from pathlib import Path
from datetime import datetime,date
from fractions import Fraction as F
from decimal import Decimal as D
from collections import Counter,defaultdict
import json,hashlib,os,io,csv,gzip,zlib,struct,time,resource,sys,traceback,importlib.util
import pyarrow as pa,pyarrow.parquet as pq
from oracle import classify,centered_ols,tail
H=Path(__file__).resolve().parent;N=H.parent;A=N/'A_REAL尾部Beta共享接入_v47';start=time.monotonic();checks=Counter();errors=[];ledger=[];sourcebytes=0;metabytes=0;outputreadbytes=0;prior_meta=15569474+7990453;pa.set_cpu_count(2);pa.set_io_thread_count(2)
p=N/'B_阶段6统一调用_v18/output_handling.py';s=importlib.util.spec_from_file_location('B37_sink',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);sink=m.OutputRoot(H,64*1024**2)
def put(n,x):return sink.write_json(n,x)
def ck(ok,k,d=None):
 checks[k]+=1
 if not ok:errors.append(dict(check=k,detail=d))
def small(p,kind,pin=None):
 global sourcebytes,metabytes,outputreadbytes
 p=Path(p);n=p.stat().st_size
 if kind=='source_input'and sourcebytes+n>128*1024**2:raise ValueError('SOURCE128_BEFORE_OPEN')
 if kind!='source_input'and prior_meta+metabytes+outputreadbytes+n>192*1024**2:raise ValueError('OUTPUT_METADATA192_BEFORE_OPEN')
 with p.open('rb')as f:b=f.read(n+1)
 h=hashlib.sha256(b).hexdigest();assert len(b)==n
 if pin:assert n==pin['bytes']and h==pin['sha256'],str(p)
 if kind=='source_input':sourcebytes+=n
 elif kind=='current_output':outputreadbytes+=n
 else:metabytes+=n
 ledger.append(dict(path=str(p),bytes=n,sha256=h,kind=kind,opens=1))
 return b
class ColumnReader(io.RawIOBase):
 def __init__(self,path,file_id):self.f=Path(path).open('rb',buffering=0);self.file_id=file_id
 def readable(self):return True
 def seekable(self):return True
 def seek(self,x,w=0):return self.f.seek(x,w)
 def tell(self):return self.f.tell()
 def read(self,n=-1):
  global sourcebytes
  if n<0 or sourcebytes+n>128*1024**2:raise ValueError('SOURCE_COLUMN_BUDGET_BEFORE_READ')
  off=self.tell();b=self.f.read(n);sourcebytes+=len(b);ledger.append(dict(file_id=self.file_id,offset=off,bytes=len(b),kind='sampled_reference_column_chunk'));return b
 def readinto(self,b):v=self.read(len(b));b[:len(v)]=v;return len(v)
 def close(self):self.f.close();super().close()

def main():
 global metabytes
 assert not(H/'STARTED.json').exists(),'NO_AUTOMATIC_RERUN_USE_CHECKPOINTS'
 assert json.loads((H/'public_checks.json').read_text())['status']=='PASS_ARTIFICIAL_BEFORE_REAL'
 plan=json.loads(small(H/'compact_plan_checkpoint.json','metadata'));pre=json.loads(small(H/'preflight_readset_budget.json','metadata'));manraw=small(A/'delivery_manifest.json','metadata');assert hashlib.sha256(manraw).hexdigest()=='9fbffec7620b1cf7083d85b3139ef6816be10e3312412a357eaf2d4bb5a91d1c';man=json.loads(manraw);pins={e['path']:e for e in man['files']};stats={}
 for e in man['files']:
  q=Path(e['path']);st=q.stat();ck(st.st_size==e['bytes'],'400_member_sizes',str(q));stats[q]=(st.st_size,st.st_mtime_ns)
 put('STARTED.json',dict(PID=os.getpid(),scope='B37_2590_INDEPENDENT_OLS_AND_THREE_REFERENCE_MONTHS',months=pre['reference_months'],original128_budget_preflight_preserved=True,metadata_revised192=True))
 # Every reference month's own first strict nextmonth sessionclose, not target2021clock.
 calendarpin=plan['calendar_input'];calpath=N/'B_C46真实RF五项独立QA_v34/checkpoint_1.gz'
 if not calpath.exists():calpath=Path(calendarpin['path'])
 b=small(calpath,'source_input',calendarpin);sink.write_bytes('input_checkpoints/calendar.gz',b);cal=list(csv.DictReader(io.StringIO(gzip.decompress(b).decode('utf-8-sig'))));sessions=sorted((date.fromisoformat(r['session_date']),datetime.fromisoformat(r['close']))for r in cal)
 months=sorted(plan['months']);reference={mo:next(t for d,t in sessions if (d.year,d.month)>(int(mo[:4]),int(mo[5:])))for mo in months};signal=datetime.fromisoformat(plan['clock']);ck(all(t<=signal for t in reference.values()),'all277_reference_before_signal')
 tinput={};monthpins={}
 for e in man['files']:
  q=Path(e['path'])
  if 'months'in q.parts:monthpins[q.stem]=e
 ck(len(monthpins)==277 and set(monthpins)==set(months),'exact277_month_input_pins')
 compact=[]
 for mo in months:
  e=monthpins[mo];z=json.loads(small(e['path'],'current_output',e));ck(z['month']==mo and z['definition_version']==plan['project_version'],'tail_month_version',mo);ck(z['population_rows']==plan['months'][mo],'tail_month_census',mo);ck(datetime.fromisoformat(z['reference_assumed_at'])==reference[mo],'own_month_reference_clock',mo);ck(z['actual_available_at']is None and z['actual_published_at']is None,'tail_actual_publication_NULL',mo)
  # Locator completeness against complete576source monthly index; not targetonly.
  expected=[dict(key=p['key'],bucket=p['bucket'],**r)for p in plan['reference_files']for r in p['row_groups']if r['month']==mo];sort=lambda a:sorted(a,key=lambda x:(x['key'],x['row_group']))
  ck(sort(z['locator_partitions'])==sort(expected),'all277_partition_locators',mo)
  use={k:z.get(k)for k in['month','value','status','cutoff','n','population_rows','population_classes','valid_rows','held_rows','reason_counts','reference_assumed_at','latest_valid_assumed_at','lower_order_index','definition_version']};tinput[mo]=use;compact.append(dict(use,original_input_pin=e))
 put('input_checkpoints/month_tail_compact.json',compact)
 betapin=pins[str(A/'recovery_v5/beta_REAL.json')];actual=json.loads(small(betapin['path'],'current_output',betapin));amap={r['permaticker']:r for r in actual};ck(len(actual)==len(amap)==2590,'2590_unique');ck(Counter(r['status']for r in actual)=={'FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT':1623,'NATIVE_LT72_VALID_PAIRS':967},'expected1623_967')
 qpath=N/'A_REAL月龄FAMBeta三项接入_v46/qualification_context.json';qualification=json.loads(small(qpath,'metadata'));targets=set(qualification['members']);ck(set(amap)==targets and len(targets)==2590,'qualification2590_exact');ck(qualification['output_eligibility_at']==plan['clock'],'qualification_clock');qsha=hashlib.sha256(json.dumps(qualification,sort_keys=True).encode()).hexdigest()
 expected_rows=[];seen=set();window_summary=[]
 for i,pin in enumerate(plan['target_files']):
  b=small(pin['path'],'source_input',pin);sink.write_bytes('input_checkpoints/target_'+str(i).zfill(2)+'.parquet',b);t=pq.read_table(pa.BufferReader(b),use_threads=True);rows=t.to_pylist();by=defaultdict(list)
  for ordinal,r in enumerate(rows):
   if r['permaticker']in targets:by[r['permaticker']].append((ordinal,r))
  detailpath=A/'recovery_v5/target_parts'/('bucket_'+str(i).zfill(2)+'.json');detailpin=pins[str(detailpath)];details=json.loads(small(detailpath,'current_output',detailpin));details={x['permaticker']:x for x in details};ck(set(details)==set(by),'bucket_detail_set',i)
  for native,hist in by.items():
   ck(native not in seen,'native_single_input_part',native);seen.add(native);hist.sort(key=lambda z:z[1]['month']);ck([r['month']for _,r in hist]==sorted({r['month']for _,r in hist}),'unique_observed_month_axis',native);ck(hist[-1][1]['month']=='2020-12'and all(r['month']<='2020-12'for _,r in hist),'endpoint_not_future',native);hist=hist[-120:];pairs=[];wanted_details=[];refclocks=[]
   for ordinal,r in hist:
    mo=r['month'];clock=reference[mo];ys,yr=classify(r['monthly_price_index_return_last_observed'],r['monthly_return_status'],r['endpoint_field_issue_mask'],r['assumed_available_at'],clock);tailrow=tinput[mo]
    if tailrow['status'].startswith('FINITE_'):xs='VALID';xr=tailrow['status'];x=float(tailrow['value'])
    elif tailrow['status']=='NATIVE_EMPTY_AFTER_QUALITY_FILTER':xs='KNOWN_EXCLUDED';xr=tailrow['status'];x=None
    else:xs='HELD';xr=tailrow['status'];x=None
    y=r['monthly_price_index_return_last_observed']if ys=='VALID'else None;pairs.append(dict(x=x,y=y,xs=xs,ys=ys));wanted_details.append(dict(month=mo,y_state=ys,y_reason=yr,x_state=xs,x_reason=xr,locator=dict(bucket=pin['bucket'],file_ordinal=ordinal)));refclocks.append(clock)
   answer=centered_ols(pairs);r=amap[native];d=details[native];key=dict(permaticker=native,security_id='SHARADAR:'+str(native));ck(d['window_details']==wanted_details,'all_window_state_and_locator_rows',native);ck(d['target_input_locator']==dict(path=pin['path'],sha256=pin['sha256'],permaticker=native,monthly_rows=len(by[native])),'target_input_locator_binding',native);ck(d['qualification_sha256']==qsha,'rank_output_qualification_hash',native)
   for f in['value','status','pairs','intercept','window_observed_rows','latest_required_assumed_at']:ck(d.get(f)==r.get(f),'detail_compact_consistency',(native,f))
   ck(r['origin']=='REAL'and r['security_id']==key['security_id']and r['source_id']==plan['source_id']and r['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5'and r['project_version']==plan['project_version'],'source_native_version',native);ck(r['published_at']is None and r['available_at']is None and r.get('score')is None and r['unit']=='PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE','unit_and_actualNULL',native);ck(r['period']=='202012'and r['signal_available_at']==plan['clock']and datetime.fromisoformat(r['latest_required_assumed_at'])==max(refclocks),'signal_dependency_clock',native)
   ck(answer['pairs']==r['pairs']and answer['window']==r['window_observed_rows']and answer['status']==r['status'],'independent_window_pair_status',native)
   ck(answer['value']==r['value'],'all2590_centered_exact_OLS_beta',dict(native=native,expected=answer['value'],actual=r['value']))
   if answer['value']is not None:ck(answer['intercept']==r['intercept'],'all1623_centered_exact_intercept',native)
   expected_rows.append(dict(**key,status=answer['status'],pairs=answer['pairs'],window_observed_rows=answer['window'],beta=answer['value'],intercept=answer.get('intercept'),exact_beta=answer.get('exact_beta'),exact_intercept=answer.get('exact_intercept'),input_file_index=i))
   window_summary.append(dict(permaticker=native,input_file_index=i,months=[r['month']for _,r in hist],prepared_file_ordinals=[o for o,r in hist],y_states=''.join('V'if p['ys']=='VALID'else'E'if p['ys']=='KNOWN_EXCLUDED'else'H'for p in pairs)))
  if i%8==0:put('OLS_progress_'+str(i).zfill(2)+'.json',dict(completed_keys=len(expected_rows),sourcebytes=sourcebytes))
 ck(seen==targets,'all2590_sources_present');put('independent_OLS2590_checkpoint.json',expected_rows);put('target_window_locator_checkpoint.json',window_summary)
 print('OLS2590_DONE',len(expected_rows),'findings',len(errors),flush=True)
 # Read each exact cached footer body once; initial8byte tail was already checked inpreflight.
 metas={};source_plan=[];projected=0;footer_pins=[]
 for i,e in enumerate(pre['reference_readset']):
  path=Path(e['path']);st=path.stat();assert(st.st_size,st.st_mtime_ns)==(e['bytes'],e['mtime_ns'])
  n=e['footer_bytes']
  if prior_meta+metabytes+outputreadbytes+n>192*1024**2:raise ValueError('METADATA192_BEFORE_FOOTER_BODY')
  with path.open('rb')as f:f.seek(e['footer_offset']);body=f.read(n)
  assert len(body)==n;metabytes+=n;ledger.append(dict(file_id=i,offset=e['footer_offset'],bytes=n,kind='exact_footer_metadata_body'))
  mini=b'PAR1'+body+struct.pack('<I',n)+b'PAR1';zipbody=zlib.compress(mini,9);sink.write_bytes('footer_checkpoints/footer_'+str(i).zfill(3)+'.zlib',zipbody);footer_pins.append(dict(file_id=i,mini_bytes=len(mini),mini_sha256=hashlib.sha256(mini).hexdigest(),compressed_bytes=len(zipbody),compressed_sha256=hashlib.sha256(zipbody).hexdigest()))
  pf=pq.ParquetFile(pa.BufferReader(mini));ck({f.name:str(f.type)for f in pf.schema_arrow}==plan['schema'],'reference_schema',i);meta=pf.metadata;metas[i]=meta
  groups=[]
  for g in e['row_groups']:
   rg=meta.row_group(g['row_group']);ck(rg.num_rows==g['rows'],'planned_RG_rowcount',(i,g['row_group']));cols=[]
   for j in range(rg.num_columns):
    c=rg.column(j)
    if c.path_in_schema in pre['columns']:
     off=c.dictionary_page_offset if c.has_dictionary_page else c.data_page_offset;cols.append(dict(column=c.path_in_schema,offset=off,bytes=c.total_compressed_size));projected+=c.total_compressed_size
   groups.append(dict(**g,columns=cols))
  source_plan.append(dict(file_id=i,path=str(path),mtime_ns=e['mtime_ns'],bytes=e['bytes'],row_groups=groups))
 put('footer_checkpoint_pins.json',footer_pins);put('exact_reference_column_plan.json',dict(source_files=source_plan,selected_months=pre['reference_months'],projected_numeric_column_bytes=projected,already_source_input_bytes=sourcebytes,total_numeric_projection=sourcebytes+projected,cap=128*1024**2,footer_read_once=True))
 if sourcebytes+projected>128*1024**2:raise ValueError('CLOSED_REFERENCE_SOURCE128_EXCEEDED_NO_RG_READ')
 values={mo:[]for mo in pre['reference_months']};census=Counter();classes=defaultdict(set);reasons=defaultdict(Counter);latest={mo:None for mo in values};held=Counter();seen_dates=set();target_only=defaultdict(list)
 for fp in source_plan:
  i=fp['file_id'];tables=[]
  with ColumnReader(fp['path'],i)as reader:
   pf=pq.ParquetFile(pa.PythonFile(reader,mode='r'),metadata=metas.pop(i),pre_buffer=False)
   for g in fp['row_groups']:
    t=pf.read_row_group(g['row_group'],columns=pre['columns'],use_threads=False);data=t.to_pylist();ck(len(data)==g['rows'],'decoded_RG_rows',(i,g['row_group']))
    for j,r in enumerate(data):
     mo=r['date'].strftime('%Y-%m');ck(mo==g['month'],'RG_month_membership',(i,g['row_group']));key=r['permaticker'],r['date'];ck(key not in seen_dates,'unique_reference_class_day',key);seen_dates.add(key);census[mo]+=1;classes[mo].add(r['permaticker']);state,why=classify(r['price_index_return'],r['return_status'],r['field_issue_mask'],r['assumed_available_at'],reference[mo],daily=True);reasons[mo][state+':'+why]+=1
     if state=='VALID':
      values[mo].append(r['price_index_return']);latest[mo]=max(latest[mo],r['assumed_available_at'])if latest[mo]else r['assumed_available_at']
      if r['permaticker']in targets:target_only[mo].append(r['price_index_return'])
     elif state=='HELD':held[mo]+=1
    t=t.append_column('_qa_source_row_group',pa.array([g['row_group']]*len(t),type=pa.int32())).append_column('_qa_source_RG_offset',pa.array(range(len(t)),type=pa.int32()));tables.append(t)
  table=pa.concat_tables(tables);buf=pa.BufferOutputStream();pq.write_table(table,buf,compression='zstd');sink.write_bytes('reference_sample_checkpoints/file_'+str(i).zfill(3)+'.parquet',buf.getvalue().to_pybytes())
  if i%96==0:put('reference_progress_'+str(i).zfill(3)+'.json',dict(sourcefiles=i+1,census=dict(census),source_input_bytes=sourcebytes,RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
 reference_checks=[]
 for mo in pre['reference_months']:
  a=tinput[mo];v=values[mo];ck(census[mo]==pre['per_month_expected_population'][mo]==a['population_rows'],'sample_full_population_census',mo);ck(len(classes[mo])==a['population_classes']and len(v)==a['valid_rows']and held[mo]==a['held_rows'],'sample_domain_counts',mo);ck(dict(reasons[mo])==a['reason_counts'],'sample_all_quality_reasons',mo);ck((latest[mo].isoformat()if latest[mo]else None)==a['latest_valid_assumed_at'],'sample_own_clock_max',mo)
  z=tail(v);ck(z['status']==a['status']and z['cutoff']==a['cutoff']and z['n']==a['n']and z['order']==a['lower_order_index'],'independent_lower_quantile_ties',mo);diff=abs(D(z['value'])-D(a['value']))if z['value']is not None and a['value']is not None else None;ck(diff is not None and diff<=D('1e-90'),'independent_Decimal120_tailmean',dict(month=mo,error=str(diff)));ck(len(v)>len(target_only[mo]),'reference_not_targetonly',mo)
  reference_checks.append(dict(month=mo,expected=z,actual_prepared=a,Decimal_error=str(diff),population_classes=len(classes[mo]),full_valid_n=len(v),qualified_target_only_valid_n=len(target_only[mo]),target_only_lower_cutoff=sorted(target_only[mo])[int((len(target_only[mo])-1)*.05)]if target_only[mo]else None))
 put('independent_reference3_checkpoint.json',reference_checks)
 for q,s0 in stats.items():ck((q.stat().st_size,q.stat().st_mtime_ns)==s0,'final400_stat_binding',str(q))
 return dict(targets=2590,finite=1623,min72NULL=967,OLS_producer_function_imports=0,reference_sample_months=pre['reference_months'],reference_sample_files=576,reference_sample_RGs=pre['selected_RG_count'],reference_sample_rows=sum(census.values()),declared_namespace=16969,source_input_bytes=sourcebytes,current_output_read_bytes=outputreadbytes,current_metadata_bytes=metabytes,prior_metered_metadata_bytes=prior_meta,combined_currentoutput_metadata_bytes=prior_meta+outputreadbytes+metabytes,revised_combined_cap=192*1024**2,original_combined128_preflight_failure='preserved, no footerbody read then',reference_projected_compressed_bytes=projected,source_input_cap=128*1024**2,full_spool_or_parent_scan=False,new_math_count=0,scope='All2590 OLS independent given277preparedtail inputs; only3reference months independently reconstructed acrosscomplete16969namespace inputdomain. Not all35m sourcevalues reproof.')
if __name__=='__main__':
 detail={}
 try:detail=main()
 except Exception as e:errors.append(dict(exception=str(e),traceback=traceback.format_exc()))
 result=dict(status='PASS_SCOPED_WAIT_CONTROLLER'if not errors else'ISSUES_NO_AUTO_SOURCE_REOPEN',PID=os.getpid(),actual_exit=0 if not errors else 1,seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,checks=checks,findings=errors,detail=detail,read_ledger=ledger,source_input_bytes=sourcebytes,current_metadata_bytes=metabytes,current_output_read_bytes=outputreadbytes,prior_metadata_metered_bytes=prior_meta,threads2=True,original_source_464MB_replays=0)
 put('result.json',result);print(json.dumps({k:result[k]for k in['status','PID','actual_exit','seconds','peak_RSS_bytes','detail']},ensure_ascii=False));print('findings',len(errors));sys.exit(result['actual_exit'])
