"""Actual fresh-process entry/import probes; no producer/checker phase or formula launched."""
from pathlib import Path
import json,subprocess,sys,sqlite3
H=Path(__file__).resolve().parent;PIPE=H.parents[1]/'本地自动流水线_2026-12-03'
def db_signature():
 with sqlite3.connect((PIPE/'runtime/state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True)as db:return db.execute('SELECT count(*),max(seq) FROM transitions').fetchone(),db.execute('SELECT id,state,identity,reason FROM tasks ORDER BY id').fetchall()
def main():
 before=db_signature();results=[]
 commands=[([str(H/'run.py'),'preflight'],0,None),([str(H/'recover.py'),'compute','fiscal162.201606.201607'],1,'ROOT_SELECTION.json'),([str(H/'run.py'),'run'],1,'ROOT_SELECTION.json'),([str(H/'state_restore.py'),'apply'],1,'compute.exit.json')]
 for args,code,needle in commands:
  r=subprocess.run([sys.executable,'-B',*args],capture_output=True,text=True);assert r.returncode==code,(args,r.stdout,r.stderr)
  if needle:assert needle in r.stderr
  results.append(dict(argv=[sys.executable,'-B',*args],returncode=r.returncode,expected_gate=needle))
 # Polluting common public names must neither redirect the private loaders nor be overwritten globally.
 source="""from pathlib import Path
import importlib.util,sys,types,runpy
H=Path(sys.argv[1]);fake={}
for name in ['verify','state','mixed_compare']:
 m=types.ModuleType(name);m.__file__='/tmp/unrelated_'+name+'.py';sys.modules[name]=m;fake[name]=m
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s);sys.modules[s.name]=b;s.loader.exec_module(b)
ns=b.bound();mixed=ns['__builtins__']['__import__']('mixed_compare',fromlist=('compare',));assert mixed.compare.__module__=='_fiscal606607_original_mixed_compare_v1'
ns['context']('fiscal162.201606.201607')
for name,m in fake.items():assert sys.modules[name]is m
sys.argv=[str(H/'run.py'),'preflight'];runpy.run_path(str(H/'run.py'),run_name='__main__')
# Original bare dependency pollution is rejected, not silently repaired.
bad=types.ModuleType('entry');bad.__file__='/tmp/unrelated_entry.py';sys.modules['entry']=bad
try:b.bound()
except AssertionError as e:assert 'FROZEN_IMPORT_NAME_POLLUTION:entry'in str(e)
else:raise AssertionError('ENTRY_POLLUTION_NOT_REJECTED')
print('COMMON_NAMES_IGNORED_FROZEN_BAD_ENTRY_REJECTED_NO_FORMULA')
"""
 r=subprocess.run([sys.executable,'-B','-c',source,str(H)],capture_output=True,text=True);assert r.returncode==0,(r.stdout,r.stderr)
 assert db_signature()==before and not list(H.glob('native/*/*.launch.json'))and not(H/'STATE_APPLY_STARTED.json').exists()
 result=dict(status='REAL_FRESH_PROCESS_ENTRY_AND_POLLUTED_IMPORT_PROBES_PASS_NO_FORMULA',front_doors=results,verify_state_mixed_names_not_used_or_global_mutated=True,wrong_original_entry_rejected=True,actual_phase_launched=False,actual_runtime_state_changed=False,factor_calls=0)
 path=H/'TEST_IMPORTS.json'
 if path.exists():assert json.loads(path.read_text())==result
 else:path.write_text(json.dumps(result,indent=2)+'\n')
 print('REAL_ENTRY_AND_IMPORT_PROBES_PASS_NO_FORMULA_NO_SQL_WRITE')
if __name__=='__main__':main()
