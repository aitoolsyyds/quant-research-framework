"""Authorized exact typed projection only. No tax ratio/feature calculation."""
import bisect,hashlib,io,json,os,resource,sys
from pathlib import Path
from datetime import date,datetime,timezone
from dataclasses import asdict
from decimal import Decimal
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(2)
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;BOARD=RUN.parent;STAGE=RUN/'阶段5顺序数据验收';AUTH=BOARD/'中控/新中控接手_2026-12-01/tax_pi正EBT五记录有界提取中控批准_v1.json'
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
if(P/'attempt_started.json').exists():raise FileExistsError('one authorized pass; preserveattempt, noautomaticreplay')
auth=json.loads(AUTH.read_text());assert auth['status']=='APPROVE_ONE_BOUNDED_CURRENT_TYPED_PROJECTION_NOT_FACTOR_ACCEPTANCE';assert pin(auth['plan']['path'])==auth['plan'];plan=json.loads(Path(auth['plan']['path']).read_text());budgets=auth['budget'];projections=plan['projections'];assert len(projections)==208 and plan['fixed_case']==auth['fixed_case'];PROD=Path(plan['state']['path']).parent
assert pin(plan['state']['path'])==plan['state']and pin(plan['spec']['path'])==plan['spec'];bundle=Path(auth['plan']['path']).parent;manifest=json.loads((bundle/'delivery_manifest.json').read_text())
for f in manifest['files']:assert pin(f['path'])==f
inventory=json.loads((bundle/'reuse_inventory.json').read_text());targets=inventory['chosen5'];assert len(targets)==5 and all(t['security_id']=='SHARADAR:199059'for t in targets);expected={(r['raw_key']['dimension'],r['raw_key']['reportperiod'],r['raw_key']['date'],r['raw_key']['fiscalperiod'])for r in targets}
sys.path.insert(0,str(STAGE/'A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
reader=Stage5Reader();identity=reader.guard_identity();approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';approval_ref={'path':str(approval),'sha256':pin(approval)['sha256']};controls=['fundamentals.date','fundamentals.dimension','fundamentals.reportperiod','fundamentals.fiscalperiod'];guards=[]
for role,field in [('PI','ebt'),('TAX','taxexp')]:
 decision=reader.read_for_use('JKP-EXT251:tax_pi',role,purpose='stage6_numeric_validation',**identity,binding={'fields':['fundamentals.'+field]+controls},stage5_approval=approval_ref);assert decision.allowed;guards.append({'role':role,'field':field,'actual_decision':asdict(decision)})
facts_guard=reader.use_guard().facts_readonly();assert facts_guard.allowed
import bounded_store
spec,state=bounded_store.whitelist(PROD,'complete_facts');assert state['status']=='COMPLETE'and state['committed_rows']==3240442
parts={p['part_id']:p for p in state['committed_parts']};groups={};stats={}
for r in projections:
 part=parts[r['part_id']];ref=part[r['kind']];assert ref==r['accepted_ref'];path=Path(r['path']);assert path.resolve()==(PROD/ref['path']).resolve()and path.resolve().is_relative_to(PROD.resolve());st=path.stat();assert(st.st_size,st.st_mtime_ns)==(ref['bytes'],ref['mtime_ns']);stats[str(path)]=(st.st_size,st.st_mtime_ns);groups.setdefault((r['kind'],str(path)),[]).append(r)
assert len(groups)==76 and len({(r['kind'],r['path'],r['row_group'])for r in projections})==208
unit_contracts=reader.field_contracts('fundamentals',['ebt','taxexp']);write('actual_guard_evidence.json',{'status':'PASS_BEFORE_TYPED_BODY_READ','registry_identity':identity,'role_decisions':guards,'facts_readonly':asdict(facts_guard),'approval':pin(approval)});write('field_contracts.json',{'contracts':unit_contracts,'unit_changes':0,'FX_conversions':0,'route':'exactArrowDecimal256; nativeUSDsnapshotnotrowcertifiedactualcurrency'})
write('attempt_started.json',{'PID':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'authorization':pin(AUTH),'plan':auth['plan'],'no_automatic_replay':True})
counters={'actual_file_read_bytes':0,'physical_decoded_rows_facts':0,'physical_decoded_rows_quality':0,'RGs_facts':0,'RGs_quality':0,'selected_facts':0,'selected_quality':0,'RSS_bytes':0,'max_batch_buffer_bytes':0};selected={'facts':[],'quality':[]};origins={};reads=[];ordinal_set=set()
class Counted(io.RawIOBase):
 def __init__(self,path):self.f=open(path,'rb',buffering=0);self.n=0
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,a,w=0):return self.f.seek(a,w)
 def read(self,n=-1):
  if n<0:raise ValueError('unbounded file-readforbidden')
  if counters['actual_file_read_bytes']+n>budgets['actual_file_read_bytes']:raise MemoryError('actualfileIOcap_pregate')
  b=self.f.read(n);self.n+=len(b);counters['actual_file_read_bytes']+=len(b);return b
 def readinto(self,b):v=self.read(len(b));b[:len(v)]=v;return len(v)
 def close(self):
  if not self.closed:self.f.close()
  super().close()
def enforce():
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024;counters['RSS_bytes']=max(counters['RSS_bytes'],rss);assert rss<=budgets['RSS_bytes'];assert counters['actual_file_read_bytes']<=budgets['actual_file_read_bytes'];assert counters['selected_facts']<=10 and counters['selected_quality']<=10
 for kind in ['facts','quality']:assert counters['physical_decoded_rows_'+kind]<=budgets[kind[:-1]+'_physical_rows_cap']if kind=='facts'else counters['physical_decoded_rows_quality']<=budgets['quality_physical_rows_cap']
def factmask(t):
 mask=pa.array([False]*len(t))
 for target in targets:
  key=target['raw_key'];m=pc.and_(pc.equal(t['ticker'],'AAPL'),pc.and_(pc.equal(t['dimension'],key['dimension']),pc.equal(t['reportperiod'],pa.scalar(date.fromisoformat(key['reportperiod'])))));mask=pc.or_(mask,m)
 return pc.fill_null(mask,False)
log(status='START_APPROVED_TYPED_208_PROJECTIONS',PID=os.getpid(),guard='PI_TAX_REAL_STAGE5_PASS',source_body_reads=0)
try:
 for kind in ['facts','quality']:
  if kind=='quality':ordinal_set={r['parquet_physical_ordinal']for t in selected['facts']for r in t.select(['parquet_physical_ordinal']).to_pylist()};assert len(ordinal_set)==5
  for (group_kind,path),requests in groups.items():
   if group_kind!=kind:continue
   part=parts[requests[0]['part_id']];localrows=0
   with Counted(path)as stream:
    with pq.ParquetFile(pa.PythonFile(stream,mode='r'),pre_buffer=False,buffer_size=0)as pf:
     for r in sorted(requests,key=lambda x:x['row_group']):
      rg=r['row_group'];assert pf.metadata.row_group(rg).num_rows==r['physical_rows'];seen=0
      for batch in pf.iter_batches(batch_size=8192,row_groups=[rg],columns=r['columns'],use_threads=False):
       t=pa.Table.from_batches([batch]);seen+=len(t);counters['physical_decoded_rows_'+kind]+=len(t);counters['max_batch_buffer_bytes']=max(counters['max_batch_buffer_bytes'],t.get_total_buffer_size());mask=factmask(t)if kind=='facts'else pc.is_in(t['parquet_physical_ordinal'],value_set=pa.array(sorted(ordinal_set),type=t['parquet_physical_ordinal'].type));out=t.filter(mask);counters['selected_'+kind]+=len(out)
       if len(out):
        selected[kind].append(out)
        if kind=='facts':
         for row in out.to_pylist():
          ordinal=row['parquet_physical_ordinal'];assert ordinal not in origins;sr=[s for s in part['source_ranges']if s['ordinal_start']<=ordinal<s['ordinal_start']+s['rows']];assert len(sr)==1;s=sr[0];offset=s['offset']+ordinal-s['ordinal_start'];assert row['source_row_group']==s['rg']and row['source_row_offset']==offset
          origins[ordinal]={'parquet_physical_ordinal':ordinal,'typed_fact_path':path,'typed_RG':rg,'typed_fact_accepted_sha256':part['facts']['sha256'],'part_id':part['part_id'],'original_source_path':spec['source_path'],'original_source_file_id':spec['source_file_id'],'original_source_RG':s['rg'],'original_source_RG_offset':offset,'sidecars':{k:{**part[k],'path':str(PROD/part[k]['path'])}for k in ['quality','errors','keys','qc']}}
       enforce()
      assert seen==r['physical_rows'];counters['RGs_'+kind]+=1;localrows+=seen
    reads.append({'kind':kind,'path':path,'actual_read_bytes':stream.n,'rowgroups':[r['row_group']for r in requests],'physical_rows':localrows,'open_count':1})
   write('progress.json',{'status':'EXTRACTING_FIXED5_INPUT_ONLY','PID':os.getpid(),**counters});log(status='FILE_COMPLETE',kind=kind,files=len(reads),**counters)
 assert len(reads)==76 and counters['RGs_facts']==counters['RGs_quality']==104;assert counters['physical_decoded_rows_facts']==counters['physical_decoded_rows_quality']==637504
 fact=pa.concat_tables(selected['facts']).sort_by('parquet_physical_ordinal');quality=pa.concat_tables(selected['quality']).sort_by('parquet_physical_ordinal');assert len(fact)==len(quality)==5;rows=fact.to_pylist();qrows=quality.to_pylist();assert [r['parquet_physical_ordinal']for r in rows]==[r['parquet_physical_ordinal']for r in qrows]
 assert {(r['dimension'],str(r['reportperiod']),str(r['date']),r['fiscalperiod'])for r in rows}==expected
 for f in ['ebt','taxexp']:assert pa.types.is_decimal256(fact[f].type)and fact[f].type.precision==76 and fact[f].type.scale==18
 pq.write_table(fact,P/'selected_facts.parquet');pq.write_table(quality,P/'selected_quality.parquet');assert pq.read_table(P/'selected_facts.parquet').equals(fact,check_metadata=True)and pq.read_table(P/'selected_quality.parquet').equals(quality,check_metadata=True)
 metadata=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(metadata/'security_master_native.csv',dtype=str,keep_default_na=False);native=master.loc[master.security_id.eq('SHARADAR:199059')];assert len(native)==1 and native.ticker.iloc[0]=='AAPL'and native.currency.iloc[0]=='USD';schedule=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=schedule.session_date.astype(str).tolist();closes=pd.to_datetime(schedule['close'],utc=True).tolist();cutoff=datetime.fromisoformat(auth['fixed_case']['decision_at']);qmap={r['parquet_physical_ordinal']:r for r in qrows};pairs=[]
 old=json.loads(Path(inventory['sample']['path']).read_text())['fundamentals']
 for row in rows:
  ordinal=row['parquet_physical_ordinal'];assert row['native_security_id']==199059 and row['ticker']=='AAPL';assert row['dimension']in('ARY','ARQ');assert row['public_date']is None;assert row['date']>=row['reportperiod'];q=qmap[ordinal]
  target=next(t for t in targets if t['raw_key']['dimension']==row['dimension']and t['raw_key']['reportperiod']==str(row['reportperiod']));reference=old[target['json_index']];assert all(row[f]==Decimal(reference[f])for f in ['ebt','taxexp']);at=closes[bisect.bisect_right(days,str(row['date']))].isoformat();assert datetime.fromisoformat(at)<=cutoff
  lineage=origins[ordinal];lineage.update(security_id='SHARADAR:199059',ticker='AAPL',dimension=row['dimension'],filing_date=str(row['date']),reportperiod=str(row['reportperiod']),fiscalperiod=row['fiscalperiod'],published_at=None,available_at=None,assumed_available_at=at,availability_model_id='D5_FINANCIAL_NEXT_SESSION_CLOSE_1_1',currency_snapshot='USD',actual_historical_currency='NOT_ROW_CERTIFIED',entity_scope='issuer_reported_amount_attached_to_direct_native_class;notpershareallocation',native_key_state=row['native_key_state'],revision_state=row['revision_state'],history_use_restriction=row['history_use_restriction'],row_issue_mask='NOT_PROJECTED_NOT_INVENTED',normalized_field_units=unit_contracts)
  for field in ['ebt','taxexp','ticker','dimension','date','reportperiod','fiscalperiod']:pairs.append({'ordinal':ordinal,'field':field,'enum':q[field],'domain_bits':q['domain__'+field],'value_present':row[field]is not None})
 write('source_refs.json',list(origins.values()));write('field_quality_pairs.json',pairs)
 # Acceptednativeversion/time core ononlythese5alreadydecodedrows, no source-reader call.
 sys.path.insert(0,str(BASE/'D_财报真实适配_v2/real_run_v1'));from native_cache import NativeCache
 frame=fact.to_pandas()
 for f in ['date','reportperiod','lastupdated']:frame[f]=frame[f].map(lambda x:str(x)if x is not None else'')
 for f in ['ebt','taxexp']:frame[f]=frame[f].map(lambda x:str(x)if x is not None else'')
 notices=pd.read_csv(metadata/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((metadata/'KHC_Assets_original_correction_overlay.json').read_text());index=pd.read_csv(STAGE/'D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False);adapter=NativeCache(frame,master,schedule.rename(columns={'close':'close_at'}),notices,overlay,index,origins);queries=[{'request_id':r['dimension']+':'+str(r['reportperiod']),'security_id':'SHARADAR:199059','dimension':r['dimension'],'decision_at':cutoff.isoformat(),'fields':['ebt','taxexp'],'history_count':1,'expected_reportperiod':str(r['reportperiod']),'expected_currency':'USD'}for r in rows];packet=adapter.read(queries);write('native_packet.json',packet)
 for path,st in stats.items():s=Path(path).stat();assert(s.st_size,s.st_mtime_ns)==st
 assert pin(plan['state']['path'])==plan['state']and pin(plan['spec']['path'])==plan['spec'];enforce()
 write('read_receipt.json',{'status':'COMPLETE_FIXED5_TYPED_INPUT_PENDING_CONTROLLER','PID':os.getpid(),'authorization':pin(AUTH),'plan':auth['plan'],'state':plan['state'],'spec':plan['spec'],'counters':counters,'per_file_reads':reads,'eachlistedfile_openedonce':True,'eachlistedRG_projection_once':True,'cache':pin(P/'selected_facts.parquet'),'quality':pin(P/'selected_quality.parquet'),'fact_schema':str(fact.schema),'quality_schema':str(quality.schema),'oldsample_twofields_10cells_exact':True,'native_packet_statuses':[r['status']for r in packet['results']],'field_quality_enum_counts':dict(pd.Series([r['enum']for r in pairs]).value_counts()),'field_domain_nonzero':sum(r['domain_bits']!=0 for r in pairs),'allselectedfacts_retained':True,'public_actual_clocks':None,'formula_values_computed':0,'formula_production_before_input_acceptance':False,'rawZIP_stringtable_reads':0,'large_file_hash_passes':0,'no_score_labels_returns_IC':True});write('progress.json',{'status':'COMPLETE_FIXED5_PENDING_CONTROLLER','PID':None,**counters});log(status='COMPLETE_FIXED5_PENDING_CONTROLLER',**counters)
except BaseException as exc:
 write('failure_retained.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'PID':os.getpid(),'type':type(exc).__name__,'error':str(exc),'counters':counters,'completed_files':reads,'automatic_replay':False});raise
