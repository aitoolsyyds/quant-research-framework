from pathlib import Path
import sys,json,hashlib,importlib.util,ctypes,struct,datetime
from decimal import Decimal
import pyarrow as pa,pyarrow.parquet as pq
ROOT=next(p for p in Path(__file__).resolve().parents if (p/'总体规划与验收标准.md').exists());F=ROOT/'因子研究与量化选股';N=F/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';P=N/'A_WAVETREND原生兼容附录_v1';O=Path(__file__).parent
load=lambda p:json.loads(p.read_text())
def check(pin):
 p=Path(pin['path']);v=p.read_bytes();assert len(v)==pin['bytes']and hashlib.sha256(v).hexdigest()==pin['sha256'];return v
def module(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
ready=load(P/'DELIVERY_READY.json');print('readykeys',list(ready))
# Validate frozen appendix and bound original C/results before quote decoding.
manifest=load(P/'delivery_manifest.json');files=manifest['files'];files=list(files.values())if isinstance(files,dict)else files
for pin in files:check(pin)
cfg=load(P/'contract.json')
for pin in cfg['bindings'].values():check(pin)
entry=F/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(entry));reader=module('root_wave_s5',entry/'reader.py').Stage5Reader();identity=reader.guard_identity();approval={'path':str(F/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'),'sha256':'ea8374f88fc918db0b8a2ed8e484c10b118e783f01d66fbfd597cbe9a273ce84'}
guards=[]
for role,field in cfg['source_field_roles'].items():
 decision=reader.read_for_use(cfg['source_id'],role,purpose='stage6_numeric_validation',**identity,binding={'fields':[field]},stage5_approval=approval);assert decision.allowed;guards.append({'role':role,'allowed':decision.allowed,'code':decision.code})
packet=check(cfg['packet']);rows=pq.read_table(pa.BufferReader(packet)).to_pylist();assert len(rows)==17367
B=module('root_wave_reviewed_B',Path(cfg['bindings']['B_review']['path']));lib=ctypes.CDLL(cfg['bindings']['native_dylib']['path']);original=Path(cfg['bindings']['old_contract']['path']).parent
raw=[x for x in load(original/'raw_results.json')if x['source_id']==cfg['source_id']];hist=pq.read_table(original/'real_history.parquet',filters=[('source_id','=',cfg['source_id'])]).to_pylist();clock=datetime.datetime.fromisoformat(cfg['score_at']);out=[];scalar_count=0;maxerr=Decimal(0)
for r in raw:
 w=sorted([x for x in rows if x['native_security_id']==r['native_security_id']and str(x['session_date'])[:10]>=r['input_start']],key=lambda x:x['session_date'])
 clean=all(x['source_observation_present']is True and x['field_issue_mask']is not None and all(x[f]is not None and x[f]>0 and not(x['field_issue_mask']&mask) for f,mask in cfg['field_masks'].items()) for x in w)
 history=[x for x in hist if x['native_security_id']==r['native_security_id']and x['execution_version']==r['execution_version']]
 if not clean:
  assert r['native_raw']is None and history==[];out.append({'id':r['native_security_id'],'seed':r['execution_version'],'status':r['value_status'],'valid':False});continue
 assert r['value_status']=='VALID'
 for x in w:assert x['published_at']is None and x['available_at']is None and x['assumed_available_at']is not None and x['assumed_available_at']<=clock
 cols={f:[x[f]for x in w]for f in cfg['field_masks']};native=B.native(cols,lib);binary,_=B.source_float(cols);ideal=B.ideal(cols,160);assert native==binary and len(history)==len(native)==len(w)-41
 for i,(v,h,q)in enumerate(zip(native,history,ideal),41):
  assert h['input_ordinal']==i
  for actual,stored,target in zip(v,h['native'],q):
   assert struct.pack('>d',actual)==struct.pack('>d',float(stored));error=abs(Decimal.from_float(actual)-target);assert error<=Decimal('1e-12')+Decimal('1e-10')*abs(target);maxerr=max(maxerr,error);scalar_count+=1
 assert native[-1]==r['native_raw'];out.append({'id':r['native_security_id'],'seed':r['execution_version'],'status':'VALID','valid':True,'vectors':len(native),'three_paths_exact':True,'ideal160_original_tolerance_pass':True})
assert len(raw)==6 and sum(r['valid']for r in out)==1 and scalar_count==1430
result={'status':'PASS_FIXED_REAL_CASE_NATIVE_AND_IDEAL160_ORIGINAL_TOLERANCE','guard_before_quote_decode':guards,'frozen_files_verified':len(files),'cases':out,'native_scalars':scalar_count,'vectors':scalar_count//2,'max_absolute_error_vs_ideal160':str(maxerr),'no_tolerance_change':True,'known_artificial_native_vs_ideal_disagreements_retained':225,'native_profile':cfg['version'],'original_source_reads':0,'effects':0,'scope':'onevalid3IDx2seedcase; five prefixmissing cases; not fullparameter or allprice magnitudes. Root reviewed/reused B independent references plus fresh C call, no third reference implementation claimed.'}
(O/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='cases'},ensure_ascii=False))
