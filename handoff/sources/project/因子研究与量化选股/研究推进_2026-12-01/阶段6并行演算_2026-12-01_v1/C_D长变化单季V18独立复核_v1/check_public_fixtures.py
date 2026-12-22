"""Execute only extracted public statistical helpers on artificial monthly grids."""
from pathlib import Path
from fractions import Fraction as F
import ast,json,math
import polars as pl
from stat_reference import mean_variance
H=Path(__file__).resolve().parent;B=H.parents[2]
p=B/'资料整理/全量因子指标目录_2026-12-01/literature/sources/jkp/src/jkp/data/aux_functions.py'
tree=ast.parse(p.read_text());wanted={'volq','standardized_unexpected'}
body=[n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name in wanted]
namespace=dict(pl=pl,col=pl.col,fl_none=lambda:pl.lit(None));exec(compile(ast.Module(body=body,type_ignores=[]),str(p),'exec'),namespace)
records=[]
def frame(values):
 return pl.DataFrame(dict(gvkey=['fixture']*61,curcd=['USD']*61,datadate=list(range(61)),count=list(range(1,62)),x=values),schema_overrides={'x':pl.Float64})
for n in [7,8,16]:
 vals=[None]*61
 for k in range(n):vals[60-3*k]=float(k+1)
 out=namespace['volq'](frame(vals),'test_std','x',16,8)['test_std'][-1]
 if n<8:assert out is None
 else:
  mean,var=mean_variance([F(k+1)for k in range(n)]);assert out is not None
  # Nearest floating sqrt bracket, not a tuned test tolerance.
  midlo=(F(math.nextafter(out,-math.inf))+F(out))/2;midhi=(F(out)+F(math.nextafter(out,math.inf)))/2
  assert midlo*midlo<=var<=midhi*midhi
 records.append(dict(case='source_volq_n'+str(n),n=n,output=out,pass_check=True))
for removed in [0,1,2]:
 vals=[None]*61
 for lag in range(0,61,3):vals[60-lag]=float(100+(lag//3)**2)
 if removed>=1:vals[60-36]=None
 if removed>=2:vals[60-33]=None
 out=namespace['standardized_unexpected'](frame(vals),'x',8,6)['x_su'][-1]
 assert (out is None)==(removed==2)
 records.append(dict(case='source_SU_old_n'+str(8-removed),n=8-removed,output=out,pass_check=True,current_delta=-16,history_excludes_current=True))
(H/'public_fixture_result.json').write_text(json.dumps(dict(status='PASS_EXTRACTED_PUBLIC_SOURCE_ARTIFICIAL_ONLY',polars=pl.__version__,checks=records,source_functions_extracted=list(wanted),D_code_imported=False,paid_rows=0),ensure_ascii=False,indent=2)+'\n')
print('PASS_PUBLIC_SOURCE_FIXTURES',len(records),pl.__version__)
