from pathlib import Path
import sys,ast,importlib.util
H=Path(__file__).resolve().parent;O=H.parent/'cross26_2012_runner_candidate_v1';sys.path.insert(0,str(O))
s=importlib.util.spec_from_file_location('_original2012handoff',O/'handoff.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
tree=ast.parse((O/'handoff.py').read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='main');text=ast.get_source_segment((O/'handoff.py').read_text(),fn)
for name in ['fullcheck_handoff.lock','WAITING_FULLCHECK.json','fullcheck_plan','FULLCHECK_TERMINAL.json']:
 old="H/'"+name+"'";assert text.count(old)==1;text=text.replace(old,"NEW/'"+name+"'")
ns=vars(m)|dict(NEW=H);exec(compile(text,str(O/'handoff.py')+':new_owner_isolated_control_only','exec'),ns)
if __name__=='__main__':ns['main']()
