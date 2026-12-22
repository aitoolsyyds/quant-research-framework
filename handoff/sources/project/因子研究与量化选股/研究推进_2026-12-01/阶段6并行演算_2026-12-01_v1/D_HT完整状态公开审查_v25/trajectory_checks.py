"""Own syntheticvectors, publicnativeC, and independently structured state shadow."""
import sys,json,math,hashlib,importlib.util,collections
from pathlib import Path
from decimal import Decimal as D,localcontext
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;B=json.loads((P/'input_bindings.json').read_text());A=Path(B['PUBLIC_CODE_READY']['path']).parent;sys.path.insert(0,str(A/'public_review'))
import full_state
from reference_full import compute as reference
from source_ring_shadow import compute as shadow
spec=importlib.util.spec_from_file_location('D25_public_native',A.parent/'A_剩余18与非close接口_v6/native.py');native=importlib.util.module_from_spec(spec);spec.loader.exec_module(native)
for x in B['public_files']+B['source_C']+B['native_public_library']:assert hashlib.sha256(Path(x['path']).read_bytes()).hexdigest()==x['sha256']
fixtures={'new_dyadic':[64+((i*7)%17)/8 for i in range(84)],'new_large_base':[2**40+i*.125 for i in range(84)],'new_impulses':[1.0 if i in [12,37,70]else 0.0 for i in range(84)]};results=[];state_checks=0
for name,x in fixtures.items():
 for kind in ['MAMA','HT']:
  actual=full_state.compute(x,kind);other=shadow(x,kind);ref=reference(x,kind);delta=[];native_delta=[];state_deltas=[];ids=['MAMA']if kind=='MAMA'else['HT_DCPHASE','HT_SINE','HT_TRENDMODE'];native_values={n:native.call('TALIB::'+n,x)[1]for n in ids}
  with localcontext()as c:
   c.prec=240
   for target,sr in zip(actual['states'],other):
    assert target['ordinal']==sr['ordinal']
    for key in ['smoothed','detrender','Q1','I1','Re','Im','period','smoothPeriod']+(['MAMA','FAMA']if kind=='MAMA'else[]):
     a=target[key];low=D(a['lo'])/D(2)**a['scale_power2'];high=D(a['hi'])/D(2)**a['scale_power2'];value=sr[key];allowance=D('1e-190')*max(D(1),abs(value));state_checks+=1
     if not low-allowance<=value<=high+allowance:state_deltas.append({'ordinal':target['ordinal'],'field':key,'shadow':str(value),'interval':a})
   for j,(target,expected)in enumerate(zip(actual['outputs'],ref)):
    for n in ids:
     for k,(entry,value)in enumerate(zip(target[n],expected[n])):
      if value is not None:
       tol=D('1e-12')+D('1e-10')*abs(value)if n=='MAMA'else D('1e-8')+D('1e-9')*abs(value)
      if entry['raw']is not None and value is not None:
       match=(entry['raw']==value)if n=='HT_TRENDMODE'else abs(D.from_float(entry['raw'])-value)<=tol
       if not match:delta.append({'ordinal':target['ordinal'],'field':n,'component':k})
      nv=native_values[n][j][k]
      if value is not None:
       match=(nv==value)if n=='HT_TRENDMODE'else math.isfinite(nv)and abs(D.from_float(nv)-value)<=tol
       if not match:native_delta.append({'ordinal':target['ordinal'],'field':n,'component':k})
  assert not delta and not state_deltas,(name,kind,delta[:1],state_deltas[:1])
  results.append({'fixture':name,'kind':kind,'states':len(actual['states']),'outputrows':len(actual['outputs']),'reference_scalar_differences':len(delta),'ring_state_differences':len(state_deltas),'native_differences_not_forced_to_pass':len(native_delta),'status_counts':dict(collections.Counter(e['status']for row in actual['outputs']for n in ids for e in row[n]))})
(P/'trajectory_results.json').write_text(json.dumps({'status':'PASS_BOUNDED_PUBLIC_TRAJECTORIES','fixtures':results,'state_scalar_checks':state_checks,'shadow_independence':'C parityring/runningWMA fromsource, no full_state or reference_full compute calls; sharesreference Decimalpi/atan primitives only, explicitly notthirdtranscendentaloracle','shadow_comparison_allowance':'1e-190*max(1,abs(shadow)) for uncertifiedDecimal220reference rounding, not changingtargetcertificate tolerance','real_data_reads':0},ensure_ascii=False,indent=2)+'\n');print('PUBLIC_TRAJECTORIES_PASS',len(results),state_checks)
