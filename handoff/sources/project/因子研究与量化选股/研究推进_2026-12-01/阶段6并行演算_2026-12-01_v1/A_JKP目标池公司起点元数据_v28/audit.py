from pathlib import Path
import csv,io,json,hashlib,gzip,os,time,resource,traceback
from collections import defaultdict,Counter
from datetime import date
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
AUTH=ROOT/'因子研究与量化选股/中控/新中控接手_2026-12-01/JKP目标池公司起点元数据有界核查中控授权_v1.json'
AUTH_SHA='600e877c4d05cca7dbb62869a9d3381c6085feff2f58455eae670de7b69677ae'
CUT='2020-12-31'
def save(name,obj):
 (H/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
def stat(p):
 s=p.stat();return dict(bytes=s.st_size,mtime_ns=s.st_mtime_ns,dev=s.st_dev,inode=s.st_ino)
def native(v):
 s=str(v);return s.removeprefix('SHARADAR:')
def unique(rows,key):
 out={}
 for r in rows:
  k=native(r[key]);assert k not in out,('duplicate',key,k);out[k]=r
 return out
def origin_state(s):
 if not s:return 'NO_SOURCE_ORIGIN'
 date.fromisoformat(s)
 if s>CUT:return 'ORIGIN_AFTER_TARGET'
 return 'LEFT_BOUNDARY_CENSORED' if s<='1997-12-31' else 'OBSERVED_VENDOR_ORIGIN_NOT_IPO'
def edge_state(edge):
 if edge.get('endpoint_state')!='DISTINCT_CLASSES_SAME_CURRENT_CIK':return 'UNRESOLVED_OR_CIK_UNVERIFIED'
 return 'DIRECT_BEFORE_DATE_CANDIDATE_NOT_VALIDITY_PROOF' if edge['date_raw']<=CUT else 'POST_TARGET_RELATION_ONLY'
def csvout(name,rows):
 if not rows:return
 with (H/name).open('x',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
def main():
 start=time.monotonic();log=(H/'run.log').open('x')
 def say(x):
  text=json.dumps(x,default=str);print(text,flush=True);log.write(text+'\n');log.flush()
 assert not (H/'read_ledger.json').exists(),'Do not repeat source reads; recover owned projected_inputs.json.gz only'
 b=AUTH.read_bytes();assert len(b)==4411 and hashlib.sha256(b).hexdigest()==AUTH_SHA;a=json.loads(b)
 assert Path(a['output_directory'])==H and sum(x['bytes'] for x in a['inputs'])==7742551
 os.environ['OMP_NUM_THREADS']='1';pa.set_cpu_count(1);pa.set_io_thread_count(1)
 ledger=[];tables=[];headers=[]
 save('started.json',dict(PID=os.getpid(),command=str(ROOT/'.venv-qlib/bin/python')+' '+str(Path(__file__).resolve()),authority_SHA256=AUTH_SHA,scope='metadata only'))
 for n,e in enumerate(a['inputs']):
  p=Path(e['path']);before=stat(p);assert before['bytes']==e['bytes'] and before['mtime_ns']==e['mtime_ns']
  with p.open('rb') as f: data=f.read(e['bytes']+1)
  sha=hashlib.sha256(data).hexdigest();assert len(data)==e['bytes'] and sha==e['sha256'];after=stat(p);assert before==after
  # Project target Parquet to entity/qualification/clock metadata only, never factor values.
  if p.suffix=='.parquet':
   pf=pq.ParquetFile(pa.BufferReader(data));hdr=pf.schema_arrow.names
   permitted={'permaticker','native_security_id','security_id','ticker','decision_time','decision_timestamp','score_time','score_clock','asof','month','eom','date','session_date','eligible','ordinary_eligible','nasdaq_eligible','qualification','eligibility_state','decision_eligible','decision_clock','assumed_available_at'}
   cols=[c for c in hdr if c in permitted or any(k in c.lower() for k in ('clock','eligib','qualif'))];assert any(c in cols for c in ['permaticker','native_security_id','security_id'])
   rows=pf.read(columns=cols,use_threads=False).to_pylist();hdr=cols
  else:
   reader=csv.DictReader(io.StringIO(data.decode('utf-8'),newline=''));hdr=reader.fieldnames;rows=list(reader)
   if n==0:
    keep={'table','permaticker','ticker','current_company_cik_candidate','CIK_state','firstpricedate','firstquarter','derived_csv_data_row_ordinal'}
    rows=[{k:v for k,v in r.items() if k in keep} for r in rows];hdr=[c for c in hdr if c in keep]
  ledger.append(dict(**e,opens=1,decodes=1,samebuffer_SHA_parse=True,before=before,after=after,rows=len(rows),projected_columns=hdr));tables.append(rows);headers.append(hdr)
  save('read_ledger.json',ledger);say(dict(stage='INPUT_VERIFIED',input=n,rows=len(rows),bytes=len(data),headers=hdr))
  del data
 # Owned compressed metadata permits post-read recovery without re-opening authorized inputs.
 encoded=json.dumps(tables,default=str,separators=(',',':')).encode();(H/'projected_inputs.json.gz').write_bytes(gzip.compress(encoded,mtime=0));del encoded
 master,target,idx,span,edges=tables
 idkey=next(c for c in ('permaticker','native_security_id','security_id') if c in headers[1]);targets=unique(target,idkey);assert len(targets)==2590
 byid=unique(master,'permaticker');index=unique(idx,'permaticker');spans=unique(span,'permaticker');groups=defaultdict(list)
 for pid,r in byid.items():
  if r['CIK_state']=='COHERENT_CURRENT_CIK_CANDIDATE':groups[r['current_company_cik_candidate']].append(pid)
 byedge=defaultdict(list)
 for e in edges:
  for field in ('left_native','right_native'):
   for pid in filter(None,e[field].split(';')):byedge[pid].append(e)
 out=[];sibling_rows={};cross=Counter();ticker_whitelist={};mismatches=[]
 for pid,t in targets.items():
  r=byid.get(pid);coherent=r is not None and r['CIK_state']=='COHERENT_CURRENT_CIK_CANDIDATE';cik=r['current_company_cik_candidate'] if coherent else '';siblings=groups[cik] if coherent else ([pid] if r else [])
  related=byedge[pid];early=[e for e in related if edge_state(e)=='DIRECT_BEFORE_DATE_CANDIDATE_NOT_VALIDITY_PROOF'];late=[e for e in related if edge_state(e)=='POST_TARGET_RELATION_ONLY'];unresolved=[e for e in related if edge_state(e)=='UNRESOLVED_OR_CIK_UNVERIFIED']
  peers=set()
  for e in early:
   for f in ('left_native','right_native'):peers.update(filter(None,e[f].split(';')))
  peers.discard(pid)
  support='MASTER_UNRESOLVED' if not r else ('CIK_MISSING_OR_UNVERIFIED' if not coherent else ('DIRECT_BEFORE_DATE_RELATION_CANDIDATE' if early else ('POST_TARGET_RELATION_ONLY' if late else 'CURRENT_CIK_ONLY_NO_DATED_SUPPORT')))
  origins=[]
  for sid in siblings:
   q=index.get(sid,{});sr=byid[sid];source=q.get('source_min_date','');ss=spans.get(sid,{});status=origin_state(source);scross='SPAN_ABSENT'
   if ss:
    dif=[k for k in ('ticker','source_min_date','source_max_date','source_rows') if ss.get(k)!=q.get(k)];scross='MATCH' if not dif else 'MISMATCH';
    if dif:mismatches.append(dict(native=sid,fields=dif,index=q,span=ss))
   first=sr['firstpricedate'];firstcheck='MATCH' if source and first==source else ('NO_SOURCE_ORIGIN' if not source else 'MISMATCH_OR_SNAPSHOT_DIFFERENCE')
   if source and source<=CUT:origins.append(source)
   sk=(cik or 'UNVERIFIED:'+pid,sid)
   sibling_rows[sk]=dict(candidate_current_CIK=cik,native_security_id=sid,ticker=sr['ticker'],is_target=sid in targets,master_record_ordinal=sr['derived_csv_data_row_ordinal'],source_min_date=source,source_max_date=q.get('source_max_date',''),source_rows=q.get('source_rows',''),master_firstpricedate=first,firstprice_crosscheck=firstcheck,span_crosscheck=scross,gap_count_within_source_span=ss.get('gap_count_within_source_span',''),quote_origin_state=status,firstquarter_documentation_only=sr['firstquarter'],historical_issuer_bridge_approved=False)
   ticker_whitelist[sk]=dict(candidate_current_CIK=cik,native_security_id=sid,ticker=sr['ticker'],current_group_only=True,firstquarter_documentation_only=sr['firstquarter'],annual_origin_unknown=True,historical_membership_requires_adoption=True)
  own=index.get(pid,{}).get('source_min_date','');candidate=min(origins) if origins else ''
  row=dict(native_security_id=pid,ticker=r['ticker'] if r else '',current_CIK_candidate=cik,current_CIK_state=r['CIK_state'] if r else 'MASTER_ABSENT',relation_support_state=support,direct_before_date_edge_records=len(early),direct_before_date_peer_classes=';'.join(sorted(peers)),post_target_edge_records=len(late),unresolved_edge_records=len(unresolved),current_candidate_sibling_count=len(siblings),siblings_outside_target_count=sum(sid not in targets for sid in siblings),own_source_min_date=own,own_origin_state=origin_state(own),candidate_current_group_min_quote_date=candidate,candidate_group_origin_state=origin_state(candidate),candidate_earlier_than_own=bool(candidate and own and candidate<own),assumed_target_clock='2021-01-04T21:00:00Z',historical_issuer_bridge_approved=False,age_value_not_computed=True)
  out.append(row);cross[support]+=1
 csvout('target_2590_company_origin_candidates.csv',out);csvout('candidate_sibling_quote_origins.csv',list(sibling_rows.values()));csvout('annual_date_projection_whitelist_PROPOSAL.csv',list(ticker_whitelist.values()))
 save('crosscheck_issues.json',dict(index_span_mismatches=mismatches,firstprice_states=dict(Counter(r['firstprice_crosscheck'] for r in sibling_rows.values())),unmatched_target_index=[pid for pid in targets if pid not in index],unmatched_target_master=[pid for pid in targets if pid not in byid]))
 summary=dict(status='COMPLETE_METADATA_JOIN_NOT_ISSUER_OR_AGE_APPROVAL',target_rows=len(out),unique_targets=len(targets),relation_support_counts=dict(cross),target_current_CIK_groups=len({r['current_CIK_candidate'] for r in out if r['current_CIK_candidate']}),candidate_sibling_rows=len(sibling_rows),siblings_outside_target_rows=sum(not r['is_target'] for r in sibling_rows.values()),unique_annual_candidate_tickers=len({r['ticker'] for r in ticker_whitelist.values()}),own_origin_states=dict(Counter(r['own_origin_state'] for r in out)),candidate_group_origin_states=dict(Counter(r['candidate_group_origin_state'] for r in out)),candidate_earlier_than_own=sum(r['candidate_earlier_than_own'] for r in out),index_span_mismatches=len(mismatches),actual_target_schema=headers[1],historical_issuer_bridge_approved=False,age_values_computed=0,phaseB_executed=False,controller_signoff=None)
 save('summary.json',summary);assert sum(cross.values())==2590 and not mismatches
 elapsed=time.monotonic()-start;rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;outbytes=sum(p.stat().st_size for p in H.iterdir() if p.is_file());assert rss<a['budgets']['RSS_per_process'] and elapsed<120 and outbytes<4194304
 result=dict(actual_exit=0,PID=os.getpid(),seconds=elapsed,RSS_bytes=rss,payload_bytes=sum(x['bytes'] for x in ledger),opens=5,output_bytes_before_final=outbytes,original_source_body_reads=0,age_calculations=0,effects=0);save('run_result.json',result);say(dict(stage='COMPLETE',**result));log.close()
if __name__=='__main__':
 try:main()
 except Exception:
  save('failure.json',dict(traceback=traceback.format_exc(),PID=os.getpid(),do_not_reopen_source_inputs=True));raise
