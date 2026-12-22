from pathlib import Path
from types import SimpleNamespace,FunctionType
import inspect,sys,json,time
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
p,l=api.config();compute,check,req,oracle,targets=api.bound();values=compute.__globals__['basis'](109467);private=values[0];original=private.run;assert original.__kwdefaults__==dict(stop_after=None,reference=None)
# These defaults come from the exact frozen original run definition, not a new input/reference value.
assert Path(original.__code__.co_filename)==api.G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1/annual.py'
class BoundaryEntered(BaseException):pass
entered=[]
def stop_before_runtime(request):entered.append(True);raise BoundaryEntered('REAL_ANNUAL_FUNCTION_ENTERED_BEFORE_NUMERIC_RUNTIME')
private.PRODUCER=SimpleNamespace(frozen_base=lambda:SimpleNamespace(runtime=stop_before_runtime));fixture=H/('adapter_boundary_fixture_'+str(time.time_ns()));fixture.mkdir();ns=compute.__globals__|dict(HERE=fixture);bound_compute=FunctionType(compute.__code__,ns,compute.__name__,compute.__defaults__,compute.__closure__)
try:bound_compute(109467)
except BoundaryEntered as exc:
 t=exc.__traceback__;actual=None
 while t:
  if t.tb_frame.f_code==original.__code__:actual=t.tb_frame.f_locals
  t=t.tb_next
 assert actual is not None and actual['reference']is original.__kwdefaults__['reference']and actual['stop_after']==12
 sig=inspect.signature(original);binding=sig.bind(actual['req'],actual['out'],appointments=actual['appointments'],targets=actual['targets'],stop_after=actual['stop_after']);binding.apply_defaults();assert binding.arguments['reference']is original.__kwdefaults__['reference']
else:raise AssertionError('REAL_ADAPTER_ANNUAL_BOUNDARY_NOT_ENTERED')
assert len(entered)==1
# Reproduce the actual old TypeError using the same original code but omitted kwdefaults.
private.run=FunctionType(original.__code__,original.__globals__,original.__name__,original.__defaults__,original.__closure__)
try:bound_compute(109467)
except TypeError as e:assert 'reference'in str(e)
else:raise AssertionError('OLD_REAL_ERROR_NOT_REPRODUCED')
assert len(entered)==1
b=api.remaining(H,api.phase_plan('109467_segment001','compute'),'compute');assert b['already_used_seconds']==p['prior_compute001_seconds']+p['prior_profile_compute001_seconds'] and b['remaining_seconds']==7200-b['already_used_seconds']
assert api.remaining(H,api.phase_plan('109467_segment002','compute'),'compute')['already_used_seconds']==0
assert api.remaining(H,api.phase_plan('109467','check'),'check')['already_used_seconds']==0
api.save(H/'TEST_RESULT.json',dict(status='REAL_ADAPTER_TO_ORIGINAL_ANNUAL_ENTRY_AND_SIGNATURE_DEFAULT0_NO_NUMERIC_RUNTIME',original_function_file=original.__code__.co_filename,signature=str(inspect.signature(original)),reference_origin='exact frozen original keyword-only default None; optional in-compute comparison callback, not market reference pool',reference_value_not_supplied_by_adapter=True,original_typeerror_reproduced=True,true_annual_body_entered=True,stopped_before_runtime=True,numeric_runtime_calls=0,source_pins_unchanged=True,budget=b,formula_calls=0));print('REAL_ANNUAL_BOUNDARY_AND_DEFAULTS0')
