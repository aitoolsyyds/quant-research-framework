from pathlib import Path
import json,hashlib,datetime,sys,csv,importlib.util,copy,ctypes
from decimal import Decimal,localcontext
import pyarrow.parquet as pq
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent; A=H.parent/'A_下一批价格计算_v1'; B=H.parents[1]/'阶段6计算正确性验收/B_RSI首批真实输入预检_v1'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
load=lambda p:json.loads(Path(p).read_text())
ready=load(A/'READY.json');contract=load(A/'contract.json')
bindings={}
def bind(p):
 p=Path(p); b={'bytes':p.stat().st_size,'sha256':sha(p)};bindings[str(p)]=b;return b
for n,b in ready['core_files'].items():assert bind(A/n)==b
for k in ['packet','input_receipt']:
 b=contract[k];assert bind(b['path'])=={k:b[k] for k in ['bytes','sha256']}
for s in contract['sources'].values():
 b=s['source_evidence'];assert bind(b['path'])=={k:b[k] for k in ['bytes','sha256']}
calendar=B/'expected_sessions.csv';bind(calendar)
with calendar.open() as f: cal=list(csv.DictReader(f))
dates=[r['session_date'] for r in cal];assert len(dates)==756 and len(set(dates))==756
end=dates.index('2020-12-31');lag=dates[end-10];assert lag=='2020-12-16'
# Sole bounded existing REAL packet read, no source stocks table read.
rows=pq.read_table(contract['packet']['path']).to_pylist();assert len(rows)==2268
out=load(A/'raw_results.json');bind(A/'raw_results.json');assert len(out)==6
spec=importlib.util.spec_from_file_location('reviewed_kernel',A/'price_kernel.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
lib=ctypes.CDLL(str(A/'pinned_reference.dylib'))
args=[ctypes.c_int,ctypes.c_int,ctypes.POINTER(ctypes.c_double),ctypes.c_int,ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_double)]
for fn in ['mom','roc']:getattr(lib,fn).argtypes=args;getattr(lib,fn).restype=ctypes.c_int
score=datetime.datetime.fromisoformat(contract['score_at']);comparisons=[];fixtures=[]
for native in contract['IDs']:
 rr=sorted((r for r in rows if r['native_security_id']==native),key=lambda r:r['session_date'])
 assert [str(r['session_date'])[:10] for r in rr]==dates
 w=rr[end-10:end+1];assert len(w)==11
 for r in rr:
  assert r['origin']=='REAL' and r['published_at'] is None and r['available_at'] is None
 for r in [w[0],w[-1]]:
  assert r['source_observation_present'] and r['close']>0 and r['assumed_available_at']<=score
  assert r['native_security_id']==native
 current=float(w[-1]['close']);past=float(w[0]['close'])
 for sid in ['TALIB::MOM','TALIB::ROC']:
  actual=[x for x in out if x['source_id']==sid and x['native_security_id']==native];assert len(actual)==1;x=actual[0]
  with localcontext() as ctx:
   ctx.prec=80; c=Decimal.from_float(current);p=Decimal.from_float(past)
   expected=c-p if sid.endswith('MOM') else (c/p-1)*100
   diff=abs(Decimal.from_float(x['raw'])-expected);assert diff<=Decimal('1e-12')+Decimal('1e-10')*abs(expected)
  # Independent ctypes wiring, full fixed grid; neither A oracle nor A native wrapper used.
  values=(ctypes.c_double*756)(*[float(r['close']) if r['close'] is not None else float('nan') for r in rr]);buf=(ctypes.c_double*756)();start=ctypes.c_int();count=ctypes.c_int()
  ret=getattr(lib,'mom' if sid.endswith('MOM') else 'roc')(0,755,values,10,ctypes.byref(start),ctypes.byref(count),buf)
  assert ret==0 and start.value==10 and count.value==746 and buf[count.value-1]==x['raw']
  assert x['value_status']=='VALID' and x['window_start']==lag and x['endpoint']==dates[end] and x['score_at']==score.isoformat()
  assert x['unit']==contract['sources'][sid]['output_unit'] and x['source_version']==contract['source_commit']
  assert all(x[k] is None for k in ['direction','score','weight','labels'])
  comparisons.append({'source_id':sid,'native_security_id':native,'lag_session':lag,'current_session':dates[end],'lag_close':past,'current_close':current,'lag_source_ordinal':w[0]['parquet_physical_ordinal'],'current_source_ordinal':w[-1]['parquet_physical_ordinal'],'raw':x['raw'],'independent_Decimal80':str(expected),'abs_diff':str(diff),'full_grid_C_exact':True,'interior_missing':sum(not r['source_observation_present'] for r in w[1:-1])})
  def check(name,ww,status):
   got=m.project_endpoint(sid,ww,10,score);assert got['status']==status,(name,got);fixtures.append({'source_id':sid,'case':name,'status':got['status']})
  bad=copy.deepcopy(w);bad[0]['source_observation_present']=False;check('missing_lag_no_compression',bad,'MISSING_REQUIRED_ENDPOINT')
  bad=copy.deepcopy(w);bad[-1]['close']=0;check('zero_stockprice_rejected',bad,'NONPOSITIVE_PRICE_ENDPOINT')
  bad=copy.deepcopy(w);bad[-1]['assumed_available_at']=score+datetime.timedelta(seconds=1);check('late_endpoint_rejected',bad,'DEPENDENCY_UNAVAILABLE')
  bad=copy.deepcopy(w);bad[5]['source_observation_present']=False;bad[5]['close']=None;check('interior_gap_no_extra_value_dependency',bad,'VALID')
  check('fixed_grid_short_no_compression',w[1:],'INSUFFICIENT_FIXED_GRID_WINDOW')
# Detect drift of all inputs incl packet and outputs after read.
for p,b in bindings.items():assert {'bytes':Path(p).stat().st_size,'sha256':sha(p)}==b
result={'status':'PASS_SCOPED_INDEPENDENT_NUMERIC_REVIEW','at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'real_rows_compared':6,'independent_C_exact_matches':6,'Decimal80_matches':6,'fixtures':fixtures,'comparisons':comparisons,'calendar_rows':756,'packet_rows':2268,'packet_read_calls':1,'new_source_body_reads':0,'core_bindings_unchanged':True,'bindings':bindings,'limitations':['fixed3 IDs/default10/one endpoint only','fixed-snapshot adjusted share basis is not historical nominal-price PIT','availability is assumed next-session close; actual public times unknown','no scores/weights/labels/IC/backtest or efficacy acceptance','entry is scoped hardcoded runner, not a general arbitrary-input clock/calendar/native validator']}
(H/'independent_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
print(json.dumps({k:result[k] for k in ['status','real_rows_compared','independent_C_exact_matches','Decimal80_matches','packet_read_calls','core_bindings_unchanged']}));print('fixtures',len(fixtures))
