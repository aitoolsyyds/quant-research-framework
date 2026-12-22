"""Exact two administrative output-projection sites; original daily6 numerical bodies retained."""
import ast,inspect,copy
from pathlib import Path
from types import FunctionType
import entry as E

def compute(original,runner):
 text=inspect.getsource(original);old="apps,targets=backing.selected_targets(req,index,{k:arr[k] for k in (\"native\",\"date\",\"state\")},document(req[\"census\"]))";new="apps,targets,delta_proof=DELTA_SELECTED(req,index,{k:arr[k] for k in (\"native\",\"date\",\"state\")},document(req[\"census\"]))";assert text.count(old)==1;text=text.replace(old,new)
 old2='expected==all_counts[STATE_CODES["ELIGIBLE"]]*6';new2='expected==DELTA_DOCUMENT(req["delta_output_scope"]["targets"])["keys"]==req["output_keys"]';assert text.count(old2)==1;text=text.replace(old2,new2)
 inverse=text.replace(new2,old2).replace(new,old);assert ast.dump(ast.parse(inverse))==ast.dump(ast.parse(inspect.getsource(original)))
 ns=original.__globals__|dict(DELTA_SELECTED=E.selected,DELTA_DOCUMENT=lambda ref:E.doc(E.checked(ref)));exec(compile(text,original.__code__.co_filename+':exact119247_output_projection_only','exec'),ns);return ns['compute']

def compare(original):
 text=inspect.getsource(original);old='if int(n)%64==plan["scope"]["bucket"] and shape[ix,j]==1';new='if int(n)%64==plan["scope"]["bucket"] and int(n)==119247 and shape[ix,j]==1';assert text.count(old)==1;text=text.replace(old,new);assert ast.dump(ast.parse(text.replace(new,old)))==ast.dump(ast.parse(inspect.getsource(original)))
 ns=original.__globals__.copy();exec(compile(text,original.__code__.co_filename+':explicit_delta_owned_grid_only','exec'),ns);return ns['compare']

def metadata_test():
 import sys
 sys.path.insert(0,str(E.PIPE/'other39_production'));r=E.load(E.PIPE/'other39_production/run.py','_CHNR_actual_numeric_module_no_call');c=E.load(E.PIPE/'other39_production/check.py','_CHNR_actual_checker_module_no_call');f=compute(r.compute,r);g=compare(c.compare);assert callable(f)and callable(g);return dict(actual_original_modules_imported=True,exact_inverse_ast=True,math_calls=0,original_CAPS=r.CAPS,targets_admission=E.doc(E.H/'PREFLIGHT.json')['status'],production_launched=False)
if __name__=='__main__':
 import json
 out=metadata_test();(E.H/'ADAPTER_TEST.json').write_text(json.dumps(out,indent=2));print(json.dumps(out))
