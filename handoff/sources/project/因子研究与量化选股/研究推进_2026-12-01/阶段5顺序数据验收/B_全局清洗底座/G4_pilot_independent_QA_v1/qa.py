"""Independent read-only RG0 replay. No production imports/writers; approved oracle only."""
from pathlib import Path
import json,hashlib,sys,os,time,platform,importlib.util,collections,traceback
from datetime import datetime,timezone
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.ipc as ipc
HERE=Path(__file__).resolve().parent
STAGE=HERE.parents[1]
A=STAGE/'全局公共清洗多表扩展_v3'
G1=STAGE/'全局公共清洗实现_v1/production'
ORACLE=STAGE/'D_全局财报持仓合同/G6_pilot_independent_QA_v1/oracle.py'
def save(n,obj): (HERE/n).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
def digest(p): return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def binding(p):
 p=Path(p).resolve();st=p.stat()
 return dict(path=str(p),bytes=st.st_size,mtime_ns=st.st_mtime_ns,sha256=digest(p))
def load(p): return json.loads(Path(p).read_text())
def log(event,**kw):
 x=dict(at_utc=datetime.now(timezone.utc).isoformat(),event=event,**kw)
 with (HERE/'operations.jsonl').open('a') as f: f.write(json.dumps(x,ensure_ascii=False,default=str)+'\n');f.flush();os.fsync(f.fileno())
 print(json.dumps(x,ensure_ascii=False,default=str),flush=True)
def encoded(vals):
 return ''.join('N:' if v is None else 'S'+str(len(v.encode('utf-8')))+':'+v for v in vals)
def main():
 if (HERE/'run_started.json').exists():raise RuntimeError('source attempt exists; never automatic rescan')
 save('scope.json',dict(tables=['daily','funds'],source_groups=[0],source_stream_cap=2,scope='independent QA only; no new production data or factors',raw_cache='local IPC safety checkpoint; not public production interface',prohibitions=['no other source RG','no source full hash','no production writes','no A converter expected values'],controller_signoff=None))
 specmod=importlib.util.spec_from_file_location('independent_oracle',ORACLE);oracle=importlib.util.module_from_spec(specmod);sys.modules[specmod.name]=oracle;specmod.loader.exec_module(oracle)
 roots={t:A/'production/tables'/t for t in ('daily','funds')}
 metadata=[];specs={};states={}
 for t,r in roots.items():
  sp=load(r/'spec.json');st=load(r/'state.json');specs[t]=sp;states[t]=st
  assert st['status']=='PARTIAL' and len(st['committed_parts'])==1
  p=st['committed_parts'][0];assert p['rows']==122880 and p['ordinal_min']==0 and p['ordinal_max']==122879
  for name in ('spec.json','state.json','catalog.json'):metadata.append(r/name)
  for n in ('facts','quality','errors','keys','qc'):
   path=r/p[n]['path'];b=binding(path)
   assert b['sha256']==p[n]['sha256'] and b['bytes']==p[n]['bytes']
   metadata.append(path)
  metadata.append((r/p['facts']['path']).with_name('receipt.json'))
  assert load(metadata[-1])==p
  for n in ('global_key_flags','global_key_qc'):
   path=r/st[n]['path'];assert binding(path)['sha256']==st[n]['sha256'];metadata.append(path)
  src=Path(sp['source_path']);ss=src.stat();pf=pq.ParquetFile(src)
  assert (ss.st_size,ss.st_mtime_ns)==(sp['source_bytes'],sp['source_mtime_ns'])
  assert pf.schema_arrow.names==[f['name'] for f in sp['fields']]
  assert pf.metadata.num_rows==sp['source_rows'] and pf.metadata.row_group(0).num_rows==122880
  assert all(f['scale_power10']==(6 if t=='daily' and f['name'] in ('ev','marketcap') else 0) for f in sp['fields'])
  assert all(sp[k] is None for k in ('published_at','available_at','assumed_available_at','csv_logical_ordinal'))
 metadata.append(ORACLE)
 ts=load(G1/'tables/tickers/state.json');metadata.append(G1/'tables/tickers/state.json')
 lookup=collections.defaultdict(lambda:collections.defaultdict(set))
 for p in ts['committed_parts']:
  path=G1/p['facts']['path'];assert digest(path)==p['facts']['sha256'];metadata.append(path)
  for row in pq.read_table(path,columns=['table','ticker','native_security_id']).to_pylist():
   if row['table'] in ('stocks','funds') and row['native_security_id'] is not None:
    lookup[row['table']][row['ticker']].add(row['native_security_id'])
 pre=[binding(p) for p in metadata];save('bindings_before.json',pre)
 code=[ORACLE,*A.glob('*.py'),*(STAGE/'全局公共清洗有界扩展_v2').glob('*.py')]
 save('code_bindings_before.json',[binding(p) for p in code])
 save('registry_before.json',binding(A/'production/catalog.json'))
 save('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),pyarrow=pa.__version__,oracle_version=oracle.VERSION,production_modules_imported=False))
 save('run_started.json',dict(pid=os.getpid(),at_utc=datetime.now(timezone.utc).isoformat(),code=binding(__file__),command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <absolute QA path>/qa.py'))
 results={};start=time.monotonic();ledger={}
 for t,r in roots.items():
  sp=specs[t];st=states[t];p=st['committed_parts'][0];names=[f['name'] for f in sp['fields']];n=p['rows']
  facts=pq.read_table(r/p['facts']['path']).to_pydict();q=pq.read_table(r/p['quality']['path']).to_pydict();keys=pq.read_table(r/p['keys']['path']).to_pydict()
  errors=pq.read_table(r/p['errors']['path']).to_pylist();expected_errors=[];qc=load(r/p['qc']['path'])
  assert facts['parquet_physical_ordinal']==list(range(n))==q['parquet_physical_ordinal']==keys['parquet_physical_ordinal']
  assert facts['source_row_group']==[0]*n and facts['source_row_offset']==list(range(n))
  assert all(facts[k]==[None]*n for k in ('candidate_native_security_id','ordinary_pool_membership','public_date'))
  assert facts['entity_kind']==['security']*n
  assert all(pa.types.is_decimal256(pq.ParquetFile(r/p['facts']['path']).schema_arrow.field(f['name']).type) for f in sp['fields'] if f['kind']=='decimal')
  counts={f['name']:collections.Counter() for f in sp['fields']};mismatch=collections.Counter();examples=[];identity=collections.Counter();duplicates=collections.defaultdict(list)
  def check(ok,kind,ordinal,field=None,actual=None,expected=None):
   if not ok:
    mismatch[kind]+=1
    if len(examples)<30:examples.append(dict(kind=kind,ordinal=ordinal,field=field,actual=str(actual),expected=str(expected)))
  # Stream initiated once only. Persist durable intent before open, never auto-rerun.
  ledger[t]=dict(source_path=sp['source_path'],row_group=0,streams_started=1,rows_consumed=0,status='STARTED')
  save('source_read_ledger.json',ledger);log('source_stream_start',table=t,row_group=0)
  pf=pq.ParquetFile(sp['source_path']);cache=HERE/(t+'_RG0_cache.arrow');pos=0;batches=0
  with cache.open('wb') as sink,ipc.new_file(sink,pf.schema_arrow) as writer:
   for batch in pf.iter_batches(batch_size=2048,row_groups=[0],columns=names,use_threads=False):
    writer.write_batch(batch);raw=batch.to_pydict();batches+=1
    for j in range(batch.num_rows):
     i=pos+j;rowbad=False;dombad=False
     for fi,f in enumerate(sp['fields']):
      name=f['name'];res=oracle.evaluate(raw[name][j],f);v=res.value;c=counts[name]
      c[oracle.CODES[res.parse_code]]+=1;c['rows']+=1;c['domain_violation_rows']+=int(res.domain_mask!=0)
      if f['kind']=='decimal' and v is not None:c['observed_numeric_zero']+=int(v==0);c['observed_numeric_negative']+=int(v<0)
      check(facts[name][i]==v,'value',i,name,facts[name][i],v)
      check(q[name][i]==res.parse_code,'parse_code',i,name,q[name][i],res.parse_code)
      check(q['domain__'+name][i]==res.domain_mask,'domain_mask',i,name,q['domain__'+name][i],res.domain_mask)
      rowbad|=res.parse_code>=4 and res.parse_code!=10;dombad|=res.domain_mask!=0
      if res.parse_code>=4:expected_errors.append(dict(parquet_physical_ordinal=i,field_index=fi,code=res.parse_code))
      for ccode in res.domain_codes:expected_errors.append(dict(parquet_physical_ordinal=i,field_index=fi,code=ccode))
     context='stocks' if t=='daily' else 'funds';ids=lookup[context].get(raw['ticker'][j],set());native=next(iter(ids)) if len(ids)==1 else None
     expected_state='EXACT_NATIVE_SNAPSHOT_'+context.upper()+'_NOT_HISTORICAL' if native is not None else 'UNRESOLVED_TABLE_CONTEXT'
     identity[expected_state]+=1
     check(facts['native_security_id'][i]==native,'native_id',i,actual=facts['native_security_id'][i],expected=native)
     check(facts['native_key_state'][i]==expected_state,'native_state',i)
     rm=1 | (2 if rowbad else 0) | (512 if dombad else 0) | (4 if native is None else 0)
     check(facts['row_issue_mask'][i]==rm,'row_mask',i,actual=facts['row_issue_mask'][i],expected=rm)
     for ki,k in enumerate(sp['candidate_keys']):
      val=oracle.parse(raw[k][j],next(f for f in sp['fields'] if f['name']==k))[0]
      val=None if val is None else str(val)
      check(keys['k'+str(ki)][i]==val,'key_value',i,k)
     rawkey=encoded([raw[k][j] for k in sp['candidate_keys']]);payload=encoded([raw[k][j] for k in names])
     check(keys['raw_key_sha256'][i]==hashlib.sha256(rawkey.encode()).hexdigest(),'rawkey_hash',i)
     check(keys['payload_sha256'][i]==hashlib.sha256(payload.encode()).hexdigest(),'payload_hash',i)
     duplicates[tuple(keys['k'+str(k)][i] for k in range(len(sp['candidate_keys'])))].append(i)
    pos+=batch.num_rows
  ledger[t].update(rows_consumed=pos,batches=batches,status='COMPLETE');save('source_read_ledger.json',ledger)
  assert pos==n
  check(sorted(errors,key=str)==sorted(expected_errors,key=str),'errors_sidecar',-1)
  for f in sp['fields']:
   name=f['name']
   for c in (*oracle.CODES,'rows','domain_violation_rows'):
    check(qc[name].get(c,0)==counts[name][c],'qc_count',-1,name+':'+c,qc[name].get(c,0),counts[name][c])
   if f['kind']=='decimal':
    for c in ('observed_numeric_zero','observed_numeric_negative'):
     check(qc[name].get(c,0)==counts[name][c],'qc_numeric_count',-1,name+':'+c,qc[name].get(c,0),counts[name][c])
  duplicate_groups=[v for v in duplicates.values() if len(v)>1]
  flags=pq.read_table(r/st['global_key_flags']['path']).to_pylist()
  # These real RG0s have no duplicate key groups, so no global key flags expected.
  check(not duplicate_groups and not flags,'duplicate_QC',-1)
  save(t+'_field_counts.json',{k:dict(v) for k,v in counts.items()})
  results[t]=dict(status='PASS_RG0_VALUES_PARSE_DOMAIN_AND_CONTEXT' if not mismatch else 'ISSUES',rows=pos,source_fields=len(names),value_cells=pos*len(names),parse_code_cells=pos*len(names),domain_mask_cells=pos*len(names),native_and_context_rows=pos,original_source_streams=1,row_group=0,batches=batches,cache=binding(cache),mismatches=dict(mismatch),examples=examples,error_sidecar_rows=len(errors),identity_counts=dict(identity),duplicate_groups=len(duplicate_groups),source_table_rows=sp['source_rows'],remaining_source_rows=sp['source_rows']-pos,publication_times='actual and assumed remain NULL; date/lastupdated not publication',ordinary_pool='membership NULL; funds not eligible ordinary stock by this QA',native_scope='exact table-scoped current snapshot; not historical qualification',decimal_contract='decimal256(76,18), exact oracle; only daily ev/marketcap power6',unit_economic_limit='source unit/role contract checked; no strict vintage or precise company/class ME certification')
  save(t+'_result.json',results[t]);log('table_complete',table=t,rows=pos,mismatches=dict(mismatch))
 post=[binding(p) for p in metadata];save('bindings_after.json',post);assert pre==post,'pilot data or metadata binding drift'
 save('code_bindings_after.json',[binding(p) for p in code]);save('registry_after.json',binding(A/'production/catalog.json'))
 report=dict(status='PASS_TWO_RG0_INDEPENDENT_QA' if all(x['status'].startswith('PASS') for x in results.values()) else 'ISSUES',tables=results,total_rows=sum(x['rows'] for x in results.values()),value_cells=sum(x['value_cells'] for x in results.values()),parse_code_cells=sum(x['parse_code_cells'] for x in results.values()),domain_mask_cells=sum(x['domain_mask_cells'] for x in results.values()),source_streams=2,source_bindings_unchanged=True,pilot_bindings_unchanged=pre==post,code_changed=[x['path'] for x,y in zip(load(HERE/'code_bindings_before.json'),load(HERE/'code_bindings_after.json')) if x!=y],wall_seconds=time.monotonic()-start,stage5_signoff=None,full_table_QA=False,production_writes=0,new_factors=0)
 save('result.json',report);log('complete',status=report['status'],value_cells=report['value_cells'])
 return 0 if report['status'].startswith('PASS') else 2
if __name__=='__main__':
 try:rc=main()
 except BaseException as e:
  save('failure.json',dict(error=str(e),traceback=traceback.format_exc(),source_rescan_authorized=False));raise
 save('exit.json',dict(exit_code=rc,at_utc=datetime.now(timezone.utc).isoformat()));sys.exit(rc)
