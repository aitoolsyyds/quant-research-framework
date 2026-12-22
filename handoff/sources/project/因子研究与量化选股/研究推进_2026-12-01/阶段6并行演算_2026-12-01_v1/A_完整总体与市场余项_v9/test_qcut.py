import sys
sys.dont_write_bytecode=True
from pathlib import Path
import inspect,hashlib,json,math
import pandas as pd,numpy as np
import numpy.lib._function_base_impl as ni
from source_qcut import source,scalar_source_reference,exact_math_reference,momrev,PROFILE
H=Path(__file__).resolve().parent
fixtures={'ordinary20':list(map(float,range(20))),'ordinary11':list(map(float,range(11))),'missing':[None,1.,4.,7.,None,8.,9.,-2.,3.,4.,2.,1.],'ties':[0.]*15+[1.]*5+[2.]*7+[3.]*3,'constant':[7.]*10,'allNULL':[None]*7,'empty':[],'smallN':[1.,2.,3.],'high_offset':[1e16+2*i for i in range(20)],'subnormal':[5e-324*(i+1)for i in range(30)],'adjacent_float':[math.nextafter(1.,2.)if i%3 else 1. for i in range(20)]}
checks=[];diagnostics=[]
for name,values in fixtures.items():
 for q in [3,5,10]:
  codes,bins=source(values,q);scalar,sbins=scalar_source_reference(values,q);assert codes==scalar,(name,q,codes,scalar)
  if any(v is not None for v in values):assert bins==sbins,(name,q,bins,sbins)
  exact,ebins=exact_math_reference(values,q);mismatch=[i for i,(a,b)in enumerate(zip(codes,exact))if a!=b]
  checks.append({'name':name,'q':q,'source_scalar_exact':True,'codes':codes,'source_bins':[v if math.isfinite(v) else repr(v) for v in bins],'ideal_math_label_differences':len(mismatch)})
  if mismatch:diagnostics.append({'fixture':name,'q':q,'indices':mismatch,'source_codes':codes,'exact_codes':exact,'source_edges':bins,'exact_edges':list(map(str,ebins))})
a=list(map(float,range(20)));rev=list(reversed(a));raw,x,y=momrev(a,rev);assert raw.count(1)==4 and raw.count(0)==4 and raw.count(None)==12
assert all(v is None for v in momrev(a,a)[0])
for v in [float('inf'),float('-inf')]:
 try:source([1.,v],5)
 except ValueError as e:assert str(e)=='INFINITE_MARGINAL_NOT_REGISTERED'
 else:raise AssertionError('inf admitted')
proof={'profile':PROFILE,'pandas':pd.__version__,'numpy':np.__version__,'source_qcut_function_sha256':hashlib.sha256(inspect.getsource(pd.qcut).encode()).hexdigest(),'source_numpy_lerp_function_sha256':hashlib.sha256(inspect.getsource(ni._lerp).encode()).hexdigest(),'source_qcut_function_path':inspect.getsourcefile(pd.qcut),'source_numpy_lerp_path':inspect.getsourcefile(ni._lerp),'source_behavior':'Observed np.linspace and round-up-nextafter policy; scalar ref independently written loops no pandas/np quantile invocation','source_integer_comparison':'exact, no tolerance','math_fraction_lane':'Separate ideal exact quantile diagnostic, not silently selected as source compatibility','checks':checks,'count':len(checks),'MomRev_positive_negative_missing_known_answers':{'long1':4,'short0':4,'otherNULL':12,'sameorder_allNULL':True},'infinite_rejections':2,'ideal_math_diagnostic_cases':len(diagnostics),'effects':0,'real_quotes_read':0}
(H/'qcut_artificial_tests_v1.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2,allow_nan=False)+'\n');(H/'qcut_source_vs_exact_math_diagnostics_v1.json').write_text(json.dumps(diagnostics,indent=2)+'\n');print('PASS33qcuts+MomRev4boundary; idealmathdifferencescases',len(diagnostics))
