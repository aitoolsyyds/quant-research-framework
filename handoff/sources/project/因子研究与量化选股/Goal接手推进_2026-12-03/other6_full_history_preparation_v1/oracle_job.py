"""Reuse original sample projection and independent ASTs for one exact frozen job."""
from pathlib import Path
import sys,json,ast,hashlib
HERE=Path(__file__).resolve().parent;ORACLE=HERE.parent/'other6_preparation'
sys.path.insert(0,str(ORACLE));import materialize_samples as m;import calculate_expected as c

def function(path,name):
 raw=path.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name==name);return ast.get_source_segment(raw,node)
def bind(own):
 m.HERE=own;c.HERE=own
 source=function(ORACLE/'materialize_samples.py','preflight');old="ready['full_keys'] == 60912";assert source.count(old)==1;source=source.replace(old,"ready['full_keys'] == plan['output_keys']");exec(compile(source,str(ORACLE/'materialize_samples.py')+':exact_full_scope_key_count','exec'),vars(m))
 source=function(ORACLE/'materialize_samples.py','materialize');old="len(appointments) == len(qualification['appointments']) == 252";assert source.count(old)==1;source=source.replace(old,"len(appointments) == len(qualification['appointments']) == plan['scope']['observations']")
 old='pin(HERE/name)';assert source.count(old)==1;source=source.replace(old,'pin(FROZEN_ORACLE_HOME/name)');m.FROZEN_ORACLE_HOME=ORACLE;exec(compile(source,str(ORACLE/'materialize_samples.py')+':ordinary_year_dimensions_and_frozen_code_location','exec'),vars(m))
 source=function(ORACLE/'calculate_expected.py','calculate');assert source.count('pin(HERE/name)')==1;source=source.replace('pin(HERE/name)','pin(FROZEN_ORACLE_HOME/name)');c.FROZEN_ORACLE_HOME=ORACLE;exec(compile(source,str(ORACLE/'calculate_expected.py')+':frozen_code_location_only','exec'),vars(c))
 return m,c
if __name__=='__main__':
 phase,task=sys.argv[1:];assert task=='other39-daily6.00.2010';own=HERE/task/'execution_v1';m,c=bind(own)
 if phase=='projection':result=m.materialize(m.pin(own/'PROJECTION_SCOPE.json'),own/'PROJECTION.json')
 elif phase=='expected':result=c.calculate(m.pin(own/'PROJECTION.json'),m.pin(own/'EXPECTED_SCOPE.json'),own/'EXPECTED_CANDIDATE.json')
 else:raise ValueError(phase)
 print(json.dumps(result))
