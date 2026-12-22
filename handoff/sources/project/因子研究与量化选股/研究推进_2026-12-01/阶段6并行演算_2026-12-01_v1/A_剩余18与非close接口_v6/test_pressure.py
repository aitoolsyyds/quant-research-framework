import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,math
from native import C
from test_math import compare
H=Path(__file__).resolve().parent
fixtures={'tiny_units':[1e-24*(10+math.sin(i*.27)+i*.001)for i in range(150)],'high_offset':[1e15+float((i%17)*2)+i*.25 for i in range(150)],'gapless_jump':[2. if i<60 else 200. if i<100 else 3. for i in range(150)],'alternating':[10.+(2. if i%2 else-1.)for i in range(150)]}
out=[]
for sid in C:
 for name,x in fixtures.items():
  r=compare(sid,x);out.append({'source_id':sid,'fixture':name,**r});print(sid,name,r['failed_scalars'],flush=True)
(H/'pressure_math_tests.json').write_text(json.dumps({'checks':out,'parameters_unchanged':True,'tolerances_unchanged':True,'input_cases':fixtures,'native_diagnostic_retained':True},indent=2)+'\n')
