"""Artificial new IDs/two dates, actual finite kernel, future and resume tests."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction
from copy import deepcopy
from dataclasses import asdict
import hashlib,json,subprocess,sys,time,os,resource
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v6')
from api import Registry,calculate_batch,H,PROJECT
AUTH={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v6/approved_artificial_roots_v1.json', 'bytes': 1192, 'sha256': '56d15d8d7f3583aaf65690b4a412fbf3c5a3acded27219d7546df4322e04329e'}
F=Path(__file__).resolve().parent/'artificial_ema';F.mkdir(parents=True,exist_ok=True)
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
r=Registry();rt=next(x for x in r.routes('TALIB::EMA')if x['project_version']=='PROJECT_STATE_SEED20180102_DAILY_v1');rec=r.data['records']['TALIB::EMA'];call=r.call('TALIB::EMA',source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'])
days=[];d=date(2018,1,2)
while len(days)<100:
 if d.weekday()<5:days.append(d)
 d+=timedelta(days=1)
clock=lambda d:datetime.combine(d,datetime.min.time(),timezone.utc).replace(hour=21).isoformat()
ids=['ARTIFICIAL:900001','ARTIFICIAL:900002'];scores=[dict(period_id='201802',observation_cutoff=days[41].isoformat(),signal_at=clock(days[42])),dict(period_id='201803',observation_cutoff=days[62].isoformat(),signal_at=clock(days[63]))]
def make_input(name,length=70,gap=False):
 folder=F/name;folder.mkdir(exist_ok=True)
 scope=dict(version='ARTIFICIAL_SCOPED_CONTEXT_V1',origin='ARTIFICIAL',security_ids=ids,observation_start=days[0].isoformat(),observation_end=days[length-1].isoformat(),signal_schedule=scores,input_frequency='daily',score_frequency='monthly',warmup=dict(mode='STRICT_PREFIX',window_units='input_bars',seed_start='2018-01-02',missing_policy='PREFIX_GAP_HOLDS_NO_RESET'),price_basis='SNAPSHOT_SPLIT_ADJUSTED_CLOSE',unit='USD_PER_SNAPSHOT_SPLIT_SHARE',clock_model_id='ARTIFICIAL_ONLY_NEXT_LOGICAL_SESSION_CLOSE',pool_binding=None)
 calendar=[dict(date=d.isoformat(),bar_close_at=clock(d),assumed_available_at=clock(days[i+1]))for i,d in enumerate(days[:length])];rows=[]
 for k,sid in enumerate(ids):
  for i,x in enumerate(calendar):
   missing=gap and sid==ids[1]and i==20
   rows.append(dict(security_id=sid,date=x['date'],close=None if missing else 100+k*20+i,quality='CACHE_GAP'if missing else'VALID',observed=not missing,actual_available_at=None,assumed_available_at=x['assumed_available_at'],source_ordinal=None if missing else k*length+i,snapshot_id='ARTIFICIAL_GENERATED_V1'))
 payload=folder/'input.json';put(payload,rows);manifest=dict(schema='SUPPLIED_PREPARED_INPUT_V1',origin='ARTIFICIAL',snapshot_id='ARTIFICIAL_GENERATED_V1',scope=scope,columns=list(rows[0]),rows=len(rows),payload=pin(payload),calendar=calendar);mp=folder/'manifest.json';put(mp,manifest);assert payload.stat().st_size<=1048576
 return scope,pin(mp),rows
start=time.monotonic();checks=[]
def assert_values(rows,source,gap=False):
 assert len(rows)==4;assert len({(x.source_id,x.security_id,x.period_id,x.component_id)for x in rows})==4
 bykey={(x.security_id,x.period_id):x for x in rows}
 for k,sid in enumerate(ids):
  for s in scores:
   cutoff=days.index(date.fromisoformat(s['observation_cutoff']));window=list(range(cutoff+1));x=bykey[sid,s['period_id']]
   if gap and sid==ids[1]and 20 in window:assert x.raw_value is None and x.value_status=='CACHE_GAP'
   else:
    exact=sum((Fraction(100+k*20+i)for i in range(30)),Fraction())/30
    for i in range(30,cutoff+1):exact=Fraction(2,31)*(100+k*20+i)+Fraction(29,31)*exact
    assert abs(Fraction(x.raw_value)-exact)<Fraction(1,10**11)and x.value_status=='VALID',(sid,s,x.raw_value,exact)
   assert x.latest_input_available_at==s['signal_at']and x.security_id.startswith('ARTIFICIAL:')

def run(name,scope,binding,**ex):
 rows,receipts=calculate_batch([call],scope=scope,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/name),resume=False,**ex),registry=r);assert_values(rows,None);return rows,receipts
scope,binding,source=make_input('base_input');rows,receipt=run('whole',scope,binding);assert len(receipt[0]['kernel_calls'])==2 and receipt[0]['payload_decodes']==1;checks.append(dict(test='new2_artificial_IDs_two_periods_Fraction',status='PASS',rows=4,receipt=receipt[0]))
# Future values appended, same two earlier score schedules; no full-data model fit.
s2,b2,src2=make_input('future_input',90);future,fr=run('future',s2,b2);assert[(x.security_id,x.period_id,x.raw_value,x.value_status,x.latest_input_available_at)for x in rows]==[(x.security_id,x.period_id,x.raw_value,x.value_status,x.latest_input_available_at)for x in future];checks.append(dict(test='append_future_invariant',status='PASS'))
# One score per call is chunk equivalent, while the whole context is shared and unchanged.
chunk=[]
for i,s in enumerate(scores):
 sc=deepcopy(scope);sc['signal_schedule']=[s];m=json.loads(Path(binding['path']).read_text());m['scope']=sc;mp=F/('manifest_chunk_'+str(i)+'.json');put(mp,m)
 out,rr=calculate_batch([call],scope=sc,input_manifest=pin(mp),execution=dict(root_authorization=AUTH,artifact_root=str(F/('chunk_'+str(i))),resume=False),registry=r);chunk.extend(out)
assert sorted((x.security_id,x.period_id,x.raw_value)for x in chunk)==sorted((x.security_id,x.period_id,x.raw_value)for x in rows);checks.append(dict(test='single_vs_time_chunks_equal',status='PASS'))
# Actual child exit1 at a durable commit; continuation uses same code/input graph.
request=dict(calls=[call],scope=scope,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/'resume'),resume=False,artificial_interrupt_after_commits=1))
qp=F/'interrupt_request.json';put(qp,request)
command=[str(PROJECT/'.venv-qlib/bin/python'),'-B','-c',"import sys,json;from api import calculate_batch;q=json.load(open(sys.argv[1]));calculate_batch(**q)",str(qp)]
p=subprocess.run(command,cwd=H,text=True,capture_output=True);(F/'interrupt_stderr.txt').write_text(p.stderr);assert p.returncode==1 and'ARTIFICIAL_INJECTED_INTERRUPT_AFTER_ATOMIC_COMMIT'in p.stderr
first=pin(F/'resume/part_201802.json');res,rr=calculate_batch([call],scope=scope,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/'resume'),resume=True),registry=r);assert pin(F/'resume/part_201802.json')==first;assert rr[0]['commits'][0]['resumed']and not rr[0]['commits'][1]['resumed'];assert_values(res,None);checks.append(dict(test='actual_child_exit1_resume_no_duplicates_untouched_committed_part',status='PASS',command=command,child_returncode=p.returncode,receipt=rr[0]))
# A second resume must not decode even the supplied artificial payload.
res2,rr2=calculate_batch([call],scope=scope,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/'resume'),resume=True),registry=r);assert rr2[0]['payload_decodes']==0 and all(x['resumed']for x in rr2[0]['commits']);checks.append(dict(test='completed_resume_zero_payload_decode',status='PASS'))
# Calendar gap invalidates only windows using it; no drop/compression.
sg,bg,_=make_input('gap_input',gap=True);gr,gres=calculate_batch([call],scope=sg,input_manifest=bg,execution=dict(root_authorization=AUTH,artifact_root=str(F/'gap'),resume=False),registry=r);assert_values(gr,None,True);checks.append(dict(test='gap_no_compression_local_window_only',status='PASS'))
# Metadata refusals with direct Path.read_bytes tripwire for payload; code/contract still readable.
from unittest.mock import patch
payload=Path(json.loads(Path(binding['path']).read_text())['payload']['path']).resolve();original=Path.read_bytes;attempts=[]
def watch(p):
 if p.resolve()==payload:attempts.append(str(p));raise RuntimeError('PAYLOAD_TOUCHED')
 return original(p)
for label,change in [('unit',lambda s:s.update(unit='MILLION_USD')),('clock',lambda s:s['signal_schedule'][0].update(signal_at='2018-03-01T20:59:59+00:00')),('origin',lambda s:s.update(origin='REAL'))]:
 sc=deepcopy(scope);change(sc)
 with patch.object(Path,'read_bytes',watch):
  try:calculate_batch([call],scope=sc,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/('reject_'+label)),resume=False),registry=r)
  except (ValueError,AssertionError)as exc:checks.append(dict(test='reject_'+label,status='PASS',error=str(exc),payload_reads=len(attempts)))
  else:raise AssertionError('UNEXPECTED_ACCEPT_'+label)
 assert not attempts
# Wrong resume ID rejects before payload reads, after legitimate guard.
with patch.object(Path,'read_bytes',watch):
 try:calculate_batch([call],scope=scope,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/'resume'),resume=True,run_id='WRONG'),registry=r)
 except ValueError as e:assert str(e)=='RESUME_BINDING_MISMATCH'
 else:raise AssertionError('RESUME_BAD_BINDING_ACCEPT')
assert not attempts;checks.append(dict(test='wrong_resume_binding_before_payload',status='PASS'))
result=dict(status='PASS_ARTIFICIAL_S2_EMA_FULLPREFIX',checks=checks,origin='ARTIFICIAL',input_rows=len(source),input_payload_bytes=json.loads(Path(binding['path']).read_text())['payload']['bytes'],new_real_body_reads=0,PID=os.getpid(),seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,not_accepted_other_scoped_families=True)
put(F/'result.json',result);print(result['status'],len(checks))
