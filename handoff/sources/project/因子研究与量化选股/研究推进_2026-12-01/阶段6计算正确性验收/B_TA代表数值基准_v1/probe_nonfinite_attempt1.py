"""Actual pinned private-C nonfinite diagnostics; never valid-score evidence."""
from pathlib import Path
import ctypes,json,math,hashlib
from oracle import evaluate
H=Path(__file__).resolve().parent
def encode(v):
 if v is None:return None
 if math.isnan(v):return 'NaN'
 if v==math.inf:return '+Inf'
 if v==-math.inf:return '-Inf'
 return v
def main():
 lib=ctypes.CDLL(str(H/'pinned_reference.dylib'));ptr=ctypes.POINTER(ctypes.c_double)
 reports=[];checks=[]
 for kind,p in [('SMA',30),('RSI',14)]:
  fn=getattr(lib,kind.lower());fn.argtypes=[ctypes.c_int,ctypes.c_int,ptr,ctypes.c_int,ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_int),ptr];fn.restype=ctypes.c_int
  for tag,bad in [('NaN',math.nan),('+Inf',math.inf),('-Inf',-math.inf)]:
   for at in [0,5,35]:
    x=[float(i+1) for i in range(100)];x[at]=bad;n=len(x)
    arr=(ctypes.c_double*n)(*x);out=(ctypes.c_double*n)();begin=ctypes.c_int();count=ctypes.c_int()
    assert fn(0,n-1,arr,p,ctypes.byref(begin),ctypes.byref(count),out)==0
    raw=[None]*n
    for i in range(count.value):raw[begin.value+i]=out[i]
    wrapped=evaluate(kind,x,p)
    after=[dict(index=i,raw_C=encode(raw[i]),original_input_finite=math.isfinite(x[i]),raw_output_finite=(raw[i] is not None and math.isfinite(raw[i])),raw_output_usable=False,reason='NONFINITE_INPUT_ENCOUNTERED_IN_C_STATE_NO_RECOVERY_GUARANTEE',project_reset_oracle=wrapped['values'][i],project_reason=wrapped['reasons'][i]) for i in range(max(at,begin.value),n)]
    # Actual observations specific to this exact pinned C, not generic TA-Lib claims.
    if kind=='RSI':
     first=max(at,begin.value)
     if tag=='-Inf' and at==35:
      assert raw[at]==0.0 and all(v==50.0 for v in raw[at+1:]);observed='first0 then50 toend'
     else:
      assert all(v==50.0 for v in raw[first:]);observed='50 toend aftercontamination'
    else:
     # Inf enters carried sum; once removed inf-inf becomes NaN, never recovery.
     assert all(v is not None and not math.isfinite(v) for v in raw[max(at,begin.value):])
     observed='nonfinite toend; Inf subtraction eventuallyNaN'
    checks.append(dict(kind=kind,invalid=tag,index=at,actual_observation=observed,passed=True))
    reports.append(dict(kind=kind,period=p,invalid_type=tag,invalid_index=at,input_origin='ARTIFICIAL',
                        input_description='1..100 with one replacednonfinite',begin=begin.value,count=count.value,
                        raw_values=[encode(v) for v in raw],raw_post_invalid_validity='ALL_UNUSABLE,includingfinite50/0',
                        project_gap_policy='reject nonfinite fromkernel,reset finite segments; distinct project calculationversion',
                        project_first_rewarmed_output_index=next((i for i in range(at+1,n) if wrapped['values'][i] is not None),None),
                        post_invalid_trace=after))
 result=dict(status='PASS_RAW_SOURCE_CHARACTERIZATION_NOT_VALID_NUMERIC_OUTPUTS',exact_library_sha256=hashlib.sha256((H/'pinned_reference.dylib').read_bytes()).hexdigest(),cases=18,checks=checks,details=reports,source_nonfinite_contract='Not accepted in this numerical-oracle valid-input contract; no general library promise inferred',finite50_or0_is_not_usable=True,real_data_reads=0,production_implementation_changed=False)
 (H/'raw_nonfinite_full_probe.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
 print(json.dumps(dict(status=result['status'],cases=18,finite_outputs_after_invalid_usable=False)))
if __name__=='__main__':main()
