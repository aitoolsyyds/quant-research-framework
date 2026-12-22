"""One-process function-global adapter; original queue/output/native owner unchanged."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys
from observer import read
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'cross26_2013_2023_expected_queue_candidate_v1'
sys.path.insert(0,str(OLD));s=importlib.util.spec_from_file_location('_frozen_expected11_queue_observation_only',OLD/'controller.py');C=importlib.util.module_from_spec(s);s.loader.exec_module(C)
def reuse(fn,extra):return FunctionType(fn.__code__,fn.__globals__|extra,fn.__name__,fn.__defaults__,fn.__closure__)
def observation_doc(p):return read(p,C.Q)
# Only these two functions read incomplete non-atomic native files while the producer is live.
input_failure=reuse(C.input_failure,dict(doc=observation_doc))
child_snapshot=reuse(C.child_snapshot,dict(doc=observation_doc))
wait_input=reuse(C.wait_input,dict(input_failure=input_failure,child_snapshot=child_snapshot))
run_year=reuse(C.run_year,dict(wait_input=wait_input))
def preflight():
 for ref in C.doc(H/'RELEASE.json')['pins']:C.checked(ref)
 return reuse(C.preflight,dict(input_failure=input_failure,child_snapshot=child_snapshot))()
main=reuse(C.main,dict(preflight=preflight,run_year=run_year))
if __name__=='__main__':main()
