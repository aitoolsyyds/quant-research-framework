"""Only artificial call-coordinate probe of exact original Monthly methods."""
from pathlib import Path
from types import SimpleNamespace
import ast,json
from dependencies import required
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_横截面34共享上下文_v36/component.py'
def probe():
 tree=ast.parse(SOURCE.read_text());node=next(n for n in tree.body if isinstance(n,ast.ClassDef)and n.name=='Monthly');ns={'Access':object};exec(compile(ast.Module(body=[node],type_ignores=[]),'original_Monthly_artificial_coordinate_probe','exec'),ns);events=[]
 class Probe(ns['Monthly']):
  def get(self,p,t,f):events.append(['leaf',p,t,f]);return 1
  def quantile(self,label,t,fn,q):
   events.append(['rank',label,t,q]);answers={}
   for p in ['OUT','REFERENCE_WITH_OWN_OBS_LT24']:fn(p);answers[p]=q
   return answers
 op=Probe();op.ctx=SimpleNamespace(count_gate=lambda p,t:(events.append(['output_obs24',p,t])or True));assert op.value('OSAP:2026.10:MomVol','OUT',100)==10
 ranks=[e for e in events if e[0]=='rank'];assert ranks==[['rank','MomVol_Q10_short',100,10],['rank','MomVol_Q3_meanvol6_min5',100,3]];assert events[-1]==['output_obs24','OUT',100];assert sum(e[0]=='output_obs24'for e in events)==1
 for p in ['OUT','REFERENCE_WITH_OWN_OBS_LT24']:
  assert [e[2]for e in events if e[:2]==['leaf',p]and e[3]=='price_index']==list(range(94,100));assert [e[2]for e in events if e[:2]==['leaf',p]and e[3]=='monthly_volume']==list(range(95,101))
 return dict(status='EXACT_ORIGINAL_MONTHLY_ARTIFICIAL_CALL_COORDINATES_VERIFIED_NOT_REAL_MATH',events=events,first_output_dependencies=required('2010-01'),last_output_dependencies=required('2025-12'),source_lines=dict(momentum=[100,104],meanvol=[104,107],quantile=[107,113],value=[113,119]),qualification_nodes_per_output_month=1,qcut_nodes_per_output_month=2,real_data_reads=0,own_gate_calls=0,effects=False)
if __name__=='__main__':print(json.dumps(probe()))
