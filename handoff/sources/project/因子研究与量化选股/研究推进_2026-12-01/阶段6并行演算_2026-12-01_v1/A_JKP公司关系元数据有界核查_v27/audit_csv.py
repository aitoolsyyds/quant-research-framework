"""Two existing CSV payloads once each. Identity evidence only; no factor math."""
from pathlib import Path
from datetime import date,datetime,timezone
from collections import Counter,defaultdict
import csv,io,json,hashlib,sys,time,os,resource
H=Path(__file__).resolve().parent

def save(n,d):(H/n).write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')
def sha(b):return hashlib.sha256(b).hexdigest()
def stat(p):
 s=p.stat();return dict(bytes=s.st_size,mtime_ns=s.st_mtime_ns,inode=s.st_ino,dev=s.st_dev)
def cik(s):return isinstance(s,str)and s.isascii()and s.isdecimal()and len(s)==10 and bool(s.strip('0'))
def inspect_cik(candidate,url):
 import re
 if not isinstance(url,str):return 'UNRESOLVED_URL_TOKEN',set()
 found={s.zfill(10)for s in re.findall(r'[?&]CIK=(\d+)',url,re.I)}
 if not candidate:return 'MISSING_CURRENT_CIK_CANDIDATE',found
 if not cik(candidate):return 'INVALID_CIK_CANDIDATE_TOKEN',found
 if len(found)>1:return 'AMBIGUOUS_MULTIPLE_URL_CIKS',found
 if found!={candidate}:return 'CIK_URL_CANDIDATE_MISMATCH',found
 return 'COHERENT_CURRENT_CIK_CANDIDATE',found

def main():
 if (H/'started.json').exists():raise ValueError('STARTED_NO_SOURCE_REOPEN')
 start=time.monotonic();c=json.loads((H/'contract.json').read_text());b=Path(c['authority']['path']).read_bytes();assert len(b)==2339 and sha(b)==c['authority']['sha256'];a=json.loads(b);assert a['status']=='CONTROLLER_AUTHORIZE_A_LOCAL_COMPANY_IDENTITY_METADATA_REVIEW_ONLY'and a['output_directory']==str(H)
 for ref in json.loads((H/'READY.json').read_text())['files']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes']and sha(raw)==ref['sha256']
 assert [{k:r[k]for k in a['payloads'][0]}for r in c['payloads']]==a['payloads']
 save('started.json',dict(PID=os.getpid(),at_utc=datetime.now(timezone.utc).isoformat(),command=[sys.executable,'-u',str(H/'audit_csv.py')],before_payload_authority_verified=True))
 log=(H/'run.log').open('x',buffering=1)
 def say(d):v=json.dumps(d,ensure_ascii=False);print(v,flush=True);log.write(v+'\n')
 ledger=[];total=0;securities=[];relations=[];headers={};counts={};by_native=defaultdict(list);by_ticker=defaultdict(list);groups=defaultdict(list);errors=[]
 for ref in c['payloads']:
  path=Path(ref['path']);before=stat(path);assert before['bytes']==ref['bytes']and before['mtime_ns']==ref['mtime_ns'];assert total+ref['bytes']<=c['budgets']['payload_total_bytes'];say(dict(stage='READ_START',file=path.name,bytes=ref['bytes']))
  with path.open('rb')as f:raw=f.read(ref['bytes']+1)
  total+=len(raw);digest=sha(raw);assert len(raw)==ref['bytes'];assert ref['existing_frozen_sha256']is None or digest==ref['existing_frozen_sha256'];text=raw.decode('utf-8-sig');del raw
  stream=io.StringIO(text,newline='');reader=csv.DictReader(stream);header=reader.fieldnames;assert header and len(set(header))==len(header);headers[path.name]=header;rows=0;table=Counter();state=Counter();source_keys=Counter();missing=Counter()
  for ordinal,r in enumerate(reader):
   rows+=1
   if None in r:raise ValueError('CSV_ROW_EXCEEDS_HEADER')
   for k in header:
    if r.get(k)in ['',None]:missing[k]+=1
   if path.name=='security_master_native.csv':
    fields=['table','permaticker','ticker','security_id','current_company_cik_candidate','secfilings','relatedtickers','firstpricedate','firstquarter','lastupdated','isdelisted'];required={'table','permaticker','ticker','current_company_cik_candidate','secfilings'}
    if not required<=set(header):raise ValueError('SECURITY_CONTEXT_HEADER_MISSING')
    s={k:r.get(k,'')for k in fields};s['derived_csv_data_row_ordinal']=ordinal;s['CIK_state'],urls=inspect_cik(s['current_company_cik_candidate'],s['secfilings']);s['URL_CIK_candidates']=';'.join(sorted(urls));table[s['table']]+=1;state[s['CIK_state']]+=1;source_keys[(s['table'],s['permaticker'],s['ticker'])]+=1
    if s['security_id']!='SHARADAR:'+s['permaticker']:errors.append(dict(kind='SECURITY_ID_PERMATICKER_MISMATCH',row=ordinal))
    if s['table']!='stocks':errors.append(dict(kind='NON_STOCKS_TABLE_CONTEXT',row=ordinal))
    securities.append(s);by_native[s['permaticker']].append(s);by_ticker[s['ticker']].append(s)
    if s['table']=='stocks'and s['CIK_state']=='COHERENT_CURRENT_CIK_CANDIDATE':groups[s['current_company_cik_candidate']].append(s)
   else:
    required={'date','action','ticker','contraticker'}
    if not required<=set(header):raise ValueError('RELATION_HEADER_MISSING')
    s={k:r.get(k,'')for k in header};s['derived_csv_data_row_ordinal']=ordinal;relations.append(s);state[s['action']]+=1;source_keys[tuple(r.get(k,'')for k in header)]+=1
   if rows%10000==0:say(dict(stage='PARSE_PROGRESS',file=path.name,rows=rows,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
   assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<c['budgets']['RSS_per_process'];assert time.monotonic()-start<c['budgets']['seconds']
  after=stat(path);assert before==after;counts[path.name]=dict(rows=rows,table_context_counts=dict(table),state_counts=dict(state),missing_by_column=dict(missing),exact_duplicate_extra_rows=sum(n-1 for n in source_keys.values()if n>1));ledger.append(dict(path=str(path),bytes=ref['bytes'],sha256=digest,existing_frozen_sha256=ref['existing_frozen_sha256'],existing_frozen_match=(digest==ref['existing_frozen_sha256'])if ref['existing_frozen_sha256']else None,opens=1,decodes=1,same_buffer_SHA_decode=True,derived_CSV_row_namespace='zero_based_data_record_after_header_notoriginalsourceCSV_orParquet',before=before,after=after));stream.close();del text;say(dict(stage='FILE_COMPLETE',file=path.name,rows=rows,sha256=digest))
 # Current candidates remain candidates. Never union graph / relatedtickers.
 multi_cik={p:sorted({s['current_company_cik_candidate']for s in ss if s['current_company_cik_candidate']})for p,ss in by_native.items()if len({s['current_company_cik_candidate']for s in ss if s['current_company_cik_candidate']})>1}
 multi_ticker={p:sorted({s['ticker']for s in ss})for p,ss in by_native.items()if len({s['ticker']for s in ss})>1};multi_native_ticker={t:sorted({s['permaticker']for s in ss})for t,ss in by_ticker.items()if len({s['permaticker']for s in ss})>1}
 group_rows=[]
 for key,ss in sorted(groups.items()):
  group_rows.append(dict(current_CIK_candidate=key,native_classes=len({s['permaticker']for s in ss}),class_members=';'.join(sorted({s['permaticker']for s in ss})),ticker_members=';'.join(sorted({s['ticker']for s in ss})),historical_membership_verified=False,group_state='CURRENT_SNAPSHOT_CANDIDATE_ONLY_NOT_CANONICAL_ISSUER',source_rows=';'.join(str(s['derived_csv_data_row_ordinal'])for s in ss)))
 edge_rows=[];edgecounts=Counter();dates=[];pair_versions=defaultdict(list);relation_values=Counter()
 for r in relations:
  left,right=r['ticker'],r['contraticker'];ls,rs=by_ticker.get(left,[]),by_ticker.get(right,[]);rawdate=r['date']
  try:parsed=date.fromisoformat(rawdate);ds='DATE_ONLY_NO_PUBLICATION_CLOCK';dates.append(rawdate)
  except(ValueError,TypeError):parsed=None;ds='UNKNOWN_OR_INVALID_DATE'
  if len(ls)!=1 or len(rs)!=1:kind='ENDPOINT_NOT_UNIQUE_IN_CURRENT_STOCKS_MASTER'
  elif ls[0]['permaticker']==rs[0]['permaticker']:kind='SAME_NATIVE_CLASS_CURRENT_ENDPOINTS'
  elif all(s['CIK_state']=='COHERENT_CURRENT_CIK_CANDIDATE'for s in [ls[0],rs[0]]):kind='DISTINCT_CLASSES_SAME_CURRENT_CIK'if ls[0]['current_company_cik_candidate']==rs[0]['current_company_cik_candidate']else'DISTINCT_CURRENT_CIKS_NOT_SAME_ISSUER_PROOF'
  else:kind='CURRENT_CIK_MISSING_OR_UNVERIFIED_ENDPOINT'
  edgecounts[kind]+=1;relation_values[r.get('value','')]+=1;pair_versions[(left,right)].append(r)
  edge_rows.append(dict(derived_csv_data_row_ordinal=r['derived_csv_data_row_ordinal'],date_raw=rawdate,date_state=ds,action_raw=r['action'],ticker_raw=left,contraticker_raw=right,value_raw=r.get('value',''),name_raw=r.get('name',''),contraname_raw=r.get('contraname',''),endpoint_state=kind,left_native=';'.join(sorted({s['permaticker']for s in ls})),right_native=';'.join(sorted({s['permaticker']for s in rs})),left_current_CIK=';'.join(sorted({s['current_company_cik_candidate']for s in ls if s['current_company_cik_candidate']})),right_current_CIK=';'.join(sorted({s['current_company_cik_candidate']for s in rs if s['current_company_cik_candidate']})),relation_is_automatic_merge_permission=False,at_or_before_20201231=(parsed<=date(2020,12,31))if parsed else None))
 def csvwrite(name,rr,fields=None):
  fields=fields or(list(rr[0])if rr else[])
  with (H/name).open('x',newline='')as f:
   w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rr)
 csvwrite('security_CIK_candidate_audit.csv',securities);csvwrite('current_company_candidate_groups.csv',group_rows);csvwrite('dated_relation_edge_audit.csv',edge_rows)
 versions=[dict(ticker=k[0],contraticker=k[1],rows=len(v),distinct_dates=sorted({x['date']for x in v}),distinct_values=sorted({x.get('value','')for x in v}),state='MULTIPLE_OBSERVATIONS_PRESERVED_NOT_INFERRED_LIFECYCLE')for k,v in pair_versions.items()if len(v)>1]
 save('ambiguities_and_versions.json',dict(multiple_CIK_per_native=multi_cik,multiple_ticker_per_native=multi_ticker,multiple_native_per_current_ticker=multi_native_ticker,structural_errors=errors,multiple_relation_observations=versions))
 summary=dict(status='COMPLETE_CURRENT_CANDIDATE_AND_DATED_EDGE_AUDIT_NOT_HISTORICAL_BRIDGE_APPROVAL',headers=headers,counts=counts,native_classes=len(by_native),current_CIK_coherent_groups=len(groups),multiple_native_classes_sharing_current_CIK_groups=sum(x['native_classes']>1 for x in group_rows),classes_in_multiclass_current_CIK_groups=sum(x['native_classes']for x in group_rows if x['native_classes']>1),multiple_CIK_per_native=len(multi_cik),multi_native_current_ticker=len(multi_native_ticker),relation_edge_current_endpoint_states=dict(edgecounts),relation_value_raw_counts=dict(relation_values),relation_date_min=min(dates)if dates else None,relation_date_max=max(dates)if dates else None,dated_edges_at_or_before_20201231=sum(x['at_or_before_20201231']is True for x in edge_rows),dated_edges_after_20201231=sum(x['at_or_before_20201231']is False for x in edge_rows),unknown_dates=sum(x['at_or_before_20201231']is None for x in edge_rows),relation_pairs_with_multiple_records=len(versions),relatedticker_transitive_merges=0,canonical_company_ids_created=0,factor_values_created=0,history_membership_verified=False,target2590_coverage_not_joined=True)
 save('summary.json',summary);save('read_ledger.json',ledger)
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;outbytes=sum(p.stat().st_size for p in H.iterdir()if p.is_file());assert rss<c['budgets']['RSS_per_process']and outbytes<c['budgets']['output_bytes']and time.monotonic()-start<c['budgets']['seconds'];result=dict(actual_exit=0,PID=os.getpid(),seconds=time.monotonic()-start,RSS_bytes=rss,payload_bytes=total,payload_opens=2,one_each=True,output_bytes_before_final=outbytes,source_prices_fundamentals_actions_body_reads=0,age_calculations=0,external_calls=0,controller_signoff=None);save('run_result.json',result);say(dict(stage='COMPLETE',**result));log.close()
if __name__=='__main__':main()
