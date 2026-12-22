from pathlib import Path
from fractions import Fraction as F
import os,sys,json,hashlib,time,resource,shutil,traceback,collections,math
import pyarrow as pa,pyarrow.parquet as pq
import bridge
H=Path(__file__).resolve().parent;P=bridge.PLAN;R=H/'run_real1';R.mkdir(exist_ok=False);start=time.monotonic();reads=[];events=[];written=0
pa.set_cpu_count(2);pa.set_io_thread_count(2)
def audit(e,a):
 if e=='open' and isinstance(a[0],(str,bytes)):
  p=Path(os.fsdecode(a[0])).resolve()
  # Whole project scope includes public archive/calendar outside stage6 parent.
  if p.is_relative_to(H.parents[2]):events.append(dict(path=str(p),mode=str(a[1]),flags=a[2]))
sys.addaudithook(audit)
def put(n,x):
 global written
 b=(json.dumps(x,ensure_ascii=False,default=str,allow_nan=False,separators=(',',':'))+'\n').encode()
 if written+len(b)>8*1024**2:raise RuntimeError('OUTPUT8MIB_CAP')
 (R/n).write_bytes(b);written+=len(b);return dict(path=str(R/n),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def log(x):
 t=json.dumps(x,ensure_ascii=False,default=str);print(t,flush=True)
 with (R/'stdout.log').open('a') as f:f.write(t+'\n')
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
try:
 log(dict(stage='START_REAL_RF5',PID=os.getpid(),payload_opens=0))
 if shutil.disk_usage(H).free<2*1024**3:raise RuntimeError('DISK_LT2GIB')
 ready=json.loads((H/'CODE_READY.json').read_text())
 for ref in ready['pins']:
  b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'ENTRY_PIN'
 rt=bridge.Runtime()
 roles=[]
 for sid in P['source_ids']:
  q=rt.request(sid);assert q['source_version']==next(s['source_version'] for s in P['specs'] if s['source_id']==sid) and q['P_adj_field']=='stocks.close' and q['apply_adjfct'] is False and q['mask_family']=='FF3' and q['RF_route']=='JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609'
  roles.append(dict(source_id=sid,request=q,origin='REAL',guard_basis='Exact C37 approved source/window/roles plus named date-mask and completed-period purpose contracts; new fixed3 execution only, not arbitrary source role substitution'))
 put('role_version_preflight.json',roles);put('ast_boundary_proof.json',dict(boundary_changes=rt.ast_changes,normalized_original_math_AST_equal=rt.ast_numeric_constants_unchanged))
 log(dict(stage='CODE_ROLES_FIXED_BEFORE_BODY',sources=5,RSS=rss()))
 buffers=[]
 for pin in P['payload']:
  p=Path(pin['path']);assert p.stat().st_size==pin['bytes']
  with p.open('rb') as f:b=f.read(pin['bytes']+1)
  reads.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),opens=1));put('payload_IO.json',dict(reads=reads,opens=len(reads),bytes=sum(x['bytes'] for x in reads)))
  if len(b)!=pin['bytes'] or hashlib.sha256(b).hexdigest()!=pin['sha256'] or sum(x['bytes'] for x in reads)>1048576:raise RuntimeError('PAYLOAD_SHA_OR_BYTE_CAP')
  buffers.append(b)
 ff,mo,sessions=rt.parse(buffers[0],buffers[2],buffers[1]);table=pq.read_table(pa.BufferReader(buffers[3]),use_threads=True);assert table.num_rows==17367
 price=table.to_pylist();arrowbytes=table.nbytes;rt.prepare(price,ff,mo,sessions);publiccounts=dict(ff_daily=len(ff['rows']),monthly=len(mo['rows']),calendar_sessions=len(sessions));del buffers,price,table
 put('input_evidence.json',dict(public_counts=publiccounts,price_grid_rows=17367,Arrow_bytes=arrowbytes,used_price_dates=rt.ctx.dates,FF3_role='BOOLEAN_DATE_VALIDITY_ONLY',FF3_date_rows=[dict(date=d,market_nonmissing=x['market_nonmissing'],locator=x['locator'],modeled_assumed_at=x['assumed_available_at']) for d,x in rt.ctx.ff.items()],monthly_RF_rows=rt.ctx.rf,raw_source_locator_index=rt.ctx.raw_locator_index,completed_period_gate=rt.ctx.time_summary,publication_unknown=True));log(dict(stage='FOUR_INPUTS_DECODED_ONCE',payload_bytes=sum(x['bytes'] for x in reads),RSS=rss()))
 out=[];pins=[]
 for k,sid in enumerate(P['source_ids']):
  if time.monotonic()-start>600 or rss()>512*1024**2:raise RuntimeError('WALL_OR_RSS_STOP_CHECKPOINT')
  z=rt.calculate(sid);out+=z['rows'];pins.append(put(f'source_{k}.json',z));put('progress.json',dict(PID=os.getpid(),sources_done=k+1,rows=len(out),payload_opens=4,RSS=rss()));log(dict(stage='SOURCE_COMMITTED',source_id=sid,states=dict(collections.Counter(x['status'] for x in z['rows'])),RSS=rss()))
 expected={(s,'SHARADAR:'+str(n),P['period']) for s in P['source_ids'] for n in P['ids']};keys=[(r['source_id'],r['security_id'],r['period_id']) for r in out];assert len(keys)==15 and len(set(keys))==15 and set(keys)==expected
 # Independent simple raw-return literals, no producer result used to build answers.
 literal=[]
 for pid in P['ids']:
  s='SHARADAR:'+str(pid);vals=[]
  for i,d in enumerate(rt.ctx.dates):
   if not d.startswith('2020-12') or i==0:continue
   a=rt.ctx.rows[s,d]['fields']['price_index'];b=rt.ctx.rows[s,rt.ctx.dates[i-1]]['fields']['price_index']
   if a['state']=='VALID' and b['state']=='VALID' and rt.ctx.ff[d]['market_nonmissing'] and rt.ctx.rf['202012']['state']=='VALID':vals.append((d,a['value']/b['value']-1))
  zeros=sum(v==0 for d,v in vals)
  if len(vals)>=15 and zeros<10:
   for suffix,ans in [('rmax1_21d',F(max(v for d,v in vals))),('rmax5_21d',sum((F(v) for d,v in sorted(vals,key=lambda x:x[1],reverse=True)[:5]),F())/5)]:
    r=next(r for r in out if r['source_id']=='JKP153:'+suffix and r['security_id']==s)
    if r['status']=='VALID':
     ok=abs(r['raw']-float(ans))<=1e-12+1e-10*abs(float(ans));assert ok,'LITERAL_DIFF';literal.append(dict(source_id=r['source_id'],security_id=s,answer=str(ans),actual=r['raw'],pass_check=ok))
 put('small_independent_literals.json',literal)
 result=dict(status='COMPLETE_REAL_RF5_FIXED3_RETROSPECTIVE_WAIT_CONTROLLER',PID=os.getpid(),actual_exit=0,sources=5,rows=15,states=dict(collections.Counter(r['status'] for r in out)),payload_reads=reads,payload_bytes=sum(x['bytes'] for x in reads),price_Arrow_bytes=arrowbytes,seconds=time.monotonic()-start,peak_self_RSS=rss(),literal_checks=len(literal),actual_historical_publication=None,modeled_time_not_trading_availability=True,AST_math_equal=rt.ast_numeric_constants_unchanged,math_count_added=0,API_count_added=0,labels_IC_effects=0)
 put('result.json',result);put('source_outputs_manifest.json',dict(files=pins,expected_keys=15));put('open_events.json',events);log(dict(stage='TERMINAL',status=result['status'],PID=os.getpid(),states=result['states'],seconds=result['seconds'],RSS=rss()))
except BaseException:
 put('failure.json',dict(PID=os.getpid(),payload_reads=reads,seconds=time.monotonic()-start,RSS=rss(),traceback=traceback.format_exc()));put('open_events_failure.json',events);log(dict(stage='FAILED_SAVED',PID=os.getpid(),error=traceback.format_exc()));raise
