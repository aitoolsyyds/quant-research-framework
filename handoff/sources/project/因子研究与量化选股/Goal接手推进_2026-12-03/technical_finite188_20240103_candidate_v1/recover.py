"""Explicit metadata prepare or ROOT-selected finite188 numerical phase; no action on import."""
from pathlib import Path
import json,sys,os
from binding import bound
H=Path(__file__).resolve().parent;TASK='finite188.109467.20240103'
def main():
 assert len(sys.argv)==3 and sys.argv[1]in ['prepare','compute']and sys.argv[2]==TASK;kind=sys.argv[1]
 if kind=='compute':
  selection=json.loads((H/'ROOT_COMPUTE_SELECTION.json').read_text());ns,_=bound();assert selection['status']=='ROOT_EXPLICIT_FINITE188_JAN3_SINGLE_NATIVE_CALL'and selection['plan']==ns['pin'](H/'PLAN.json')and selection['code_release']==ns['pin'](H/'CODE_RELEASE.json')
 ns,proof=bound();result=ns[kind]();result['private_binding_proof']=proof;ns['save'](H/('PREPARED.json'if kind=='prepare'else'GROUP_RESULT.json'),result);print(json.dumps(result))
if __name__=='__main__':main()
