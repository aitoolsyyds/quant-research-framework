from pathlib import Path
from fractions import Fraction as F
from copy import deepcopy
from collections import Counter
import component as c
from fixtures import fixture,cell
import json,sys,os,time,resource,traceback
H=Path(__file__).resolve().parent;N=H.parent;OUT=H/'artificial_run2';OUT.mkdir(exist_ok=False);events=[];checks=[];start=time.monotonic()
def audit(e,a):
 if e!='open'or not isinstance(a[0],(str,bytes)):return
 p=Path(os.fsdecode(a[0])).resolve();w=isinstance(a[1],str)and any(x in a[1]for x in'wa+')or isinstance(a[2],int)and a[2]&3
 if p.name=='dependency_windows.json'or p.is_relative_to(N)and(p.suffix in['.parquet','.npz','.csv','.zip','.npy','.duckdb']or p.name in['raw_results.json','raw_outputs.json','full_state_trace.json']):raise RuntimeError('FORBIDDEN_REAL_OR_OLD_RESULT_WINDOW_BODY')
 if w and p.is_relative_to(N)and not p.is_relative_to(OUT):raise RuntimeError('ONLY_OWN_ARTIFICIAL_OUTPUT')
 if p.is_relative_to(N):events.append(dict(path=str(p),writing=bool(w)))
sys.addaudithook(audit)
def check(n,x):
 assert x,n;checks.append(n)
def reject(n,fn):
 try:fn()
 except(ValueError,KeyError,TypeError):checks.append(n);return
 raise AssertionError('NO_REJECTION:'+n)
def single(sid,x):return c.calculate(c.request(sid),x)
def bykey(z):return{(r['source_id'],r['security_id'],r['period_id'],r['component_id']):r for r in z['rows']}
try:
 b=c.data();x=fixture();sources=list(b['records']);paths=sys.path[:];aliases={k:sys.modules.get(k)for k in c.ALIASES};print(json.dumps(dict(PID=os.getpid(),stage='START77',sources=len(sources))),flush=True)
 allout=c.calculate_batch([c.request(s)for s in sources],x);(OUT/'main_checkpoint_ARTIFICIAL.json').write_text(json.dumps(allout,ensure_ascii=False,separators=(',',':'))+'\n');print(json.dumps(dict(stage='MAIN77_CHECKPOINTED',rows=len(allout['rows']),states=dict(Counter(r['status']for r in allout['rows'])))),flush=True);rows=allout['rows'];check('exact77_source_set',set(sources)==set(b['source_batch']['source_ids'])and len(sources)==77);check('all77_actually_called',set(r['source_id']for r in rows)==set(sources));check('sys_path_aliases_restored',sys.path==paths and all(sys.modules.get(k)is v for k,v in aliases.items()));expect={(s,p,q['period_id'],component)for s,rec in b['records'].items()for p in x['context']['ids']for q in x['context']['schedules']for component in rec['outputs']};check('complete_unique_multicomponent_keys',set(bykey(allout))==expect and len(rows)==len(expect));check('no_scores_or_REAL',all(r['score']is None and not r['REAL_permission']and r['origin']=='ARTIFICIAL'for r in rows));check('declared_scalar_types_even_NULL',all(r['scalar_kind']==b['records'][r['source_id']]['declared_types'][r['component_id']]for r in rows));check('finite_raw_clock',all(r['raw']is None or r['latest_input_available_at']is not None for r in rows));check('NULL_HELD_not_zero',all((r['raw']is not None)==(r['status']=='VALID')for r in rows))
 # Independent exact mathematical recurrences only for representative EMA and RSI.
 literals=[]
 for p in x['context']['ids']:
  values=[F.from_float(cell(x,p,i,'close')['value'])for i in range(len(x['context']['calendar']))]
  ema=sum(values[:30])/30;series={29:ema}
  for t in range(30,len(values)):ema+=(values[t]-ema)*F(2,31);series[t]=ema
  gains=[max(values[i]-values[i-1],F(0))for i in range(1,15)];loss=[max(values[i-1]-values[i],F(0))for i in range(1,15)];gain=sum(gains)/14;los=sum(loss)/14;rsi={14:100*gain/(gain+los)if gain+los else F(50)}
  for t in range(15,len(values)):
   change=values[t]-values[t-1];gain=(gain*13+max(change,F(0)))/14;los=(los*13+max(-change,F(0)))/14;rsi[t]=100*gain/(gain+los)if gain+los else F(50)
  for q in x['context']['schedules']:
   for sid,expected in [('TALIB::EMA',series[q['index']]),('TALIB::RSI',rsi[q['index']])]:
    r=bykey(allout)[sid,p,q['period_id'],'outReal'];check('literal_recurrence:'+sid+p+q['period_id'],r['raw']is not None and abs(r['raw']-float(expected))<=1e-12+1e-10*abs(float(expected)));literals.append(dict(source=sid,security_id=p,period=q['period_id'],expected_exact=str(expected),actual=r['raw']))
 # Extend a declared prefix without changing earlier outputs; no state carry or gap reset guessed.
 selected=['TALIB::EMA','TALIB::RSI','TALIB::MAMA'];q=x['context']['schedules'][0];cut=q['index'];short=deepcopy(x);short['context']['calendar']=short['context']['calendar'][:cut+1];short['context']['rows']=[r for r in short['context']['rows']if r['index']<=cut];short['context']['schedules']=[q]
 a=c.calculate_batch([c.request(s)for s in selected],short);expected={k:r for k,r in bykey(allout).items()if k[0]in selected and k[2]==q['period_id']};check('future_append_preserves_old_full_rows',bykey(a)==expected)
 z1=c.calculate_batch([c.request(s)for s in selected],x);z2=c.calculate_batch([c.request(s)for s in reversed(selected)],x);check('selected_request_order_preserves_rows',bykey(z1)==bykey(z2))
 p=x['context']['ids'][0];last=x['context']['schedules'][-1]['index'];period=x['context']['schedules'][-1]['period_id'];key=('TALIB::EMA',p,period,'outReal')
 z=deepcopy(x);cell(z,p,2,'close')['state']='UNKNOWN';rr=c.calculate_batch([c.request(s)for s in ['TALIB::EMA','TALIB::RSI']],z);check('unknown_seed_prefix_no_reset',all(r['status']=='HELD'for r in rr['rows']if r['security_id']==p))
 z=deepcopy(x);cc=cell(z,p,2,'close');cc['state']='SOURCE_NULL';cc['value']=None;rr=single('TALIB::RSI',z);check('known_missing_prefix_no_raw50_or_zero',all(r['raw']is None and r['status']=='NULL'for r in rr['rows']if r['security_id']==p))
 z=deepcopy(x);cell(z,p,last,'volume')['state']='UNKNOWN';rr=single('TALIB::EMA',z);check('unrelated_volume_not_globalAND',bykey(rr)[key]['raw']==bykey(allout)[key]['raw'])
 z=deepcopy(x);cell(z,p,last,'close')['available_at']='2099-01-01T00:00:00Z';check('future_required_close_HELD',bykey(single('TALIB::EMA',z))[key]['status']=='HELD')
 z=deepcopy(x);z['context']['schedules']=[dict(z['context']['schedules'][0],index=1,period_id=z['context']['calendar'][1]['date'][:7].replace('-',''),signal_at=z['context']['calendar'][1]['ready_at'])];rr=c.calculate_batch([c.request(s)for s in ['TALIB::EMA','TALIB::MAMA','TALIB::STC']],z);check('insufficient_initialization_NULL',all(r['status']=='NULL'and r['raw']is None for r in rr['rows']))
 z=deepcopy(x);z['seed']['indices']={p:10 for p in z['context']['ids']};z0=deepcopy(z);cell(z,p,2,'close')['state']='UNKNOWN';check('declared_seed_excludes_only_preseed_data',bykey(single('TALIB::EMA',z))==bykey(single('TALIB::EMA',z0)))
 z=deepcopy(x)
 for row in z['context']['rows']:row['fields']['close']['value']=100.
 check('RSI_flat_source50',all(r['raw']==50. for r in single('TALIB::RSI',z)['rows']))
 bad=c.request('TALIB::EMA');bad['parameters']={'optInTimePeriod':31};reject('unregistered_parameters',lambda:c.calculate(bad,x))
 z=deepcopy(x);z['seed']['indices'][p]=True;reject('bool_seed',lambda:single('TALIB::EMA',z));z=deepcopy(x);z['origin']='REAL';reject('REAL_not_supported',lambda:single('TALIB::EMA',z));z=deepcopy(x);cell(z,p,last,'close')['value']=float('nan');reject('nonfinite_input_not_rawsignal',lambda:single('TALIB::RSI',z))
 result=dict(status='EXECUTOR_PASS_77_ARTIFICIAL_RECURSIVE_COMPONENT_SELECTED_PROFILES',PID=os.getpid(),exit_code=0,checks=checks,sources=77,rows=len(rows),source_finite_count=len({r['source_id']for r in rows if r['status']=='VALID'}),per_source={s:dict(Counter(r['status']for r in rows if r['source_id']==s))for s in sources},states=dict(Counter(r['status']for r in rows)),input_rows=allout['input_rows'],input_bytes=allout['input_bytes'],cache_entries=allout['numeric_cache_entries'],seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_paid_old_value_trace_dependencywindow_reads=0,new_math_count=0,effects=0)
 (OUT/'literal_recurrences.json').write_text(json.dumps(literals,ensure_ascii=False,indent=2)+'\n');(OUT/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(OUT/'open_audit.json').write_text(json.dumps(events,ensure_ascii=False,separators=(',',':'))+'\n');print(json.dumps({k:v for k,v in result.items()if k not in['checks','per_source']},ensure_ascii=False),flush=True)
except BaseException:
 (OUT/'failure.txt').write_text(traceback.format_exc());(OUT/'checks_completed.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n');raise
