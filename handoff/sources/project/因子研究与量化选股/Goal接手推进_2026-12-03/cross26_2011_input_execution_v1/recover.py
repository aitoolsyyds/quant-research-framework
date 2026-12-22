"""ROOT-only input preparation and array QA; no factor/oracle dispatch."""
from pathlib import Path
import sys,json,importlib.util
H=Path(__file__).resolve().parent;P=H.parent/'cross26_remaining_years_preparation_v1';OWN=P/'2011/bucket_00';TASK='cross26.2011.bucket00.input'
def module():
 s=importlib.util.spec_from_file_location('_frozen_cross26_future_input',P/'entry.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def dispatch(kind,task):
 assert task==TASK,'EXACT2011_BUCKET0_INPUT_TASK'
 m=module();m.context(OWN)
 if kind=='prepare':return m.prepare_inputs(OWN,permit_real=True)
 if kind=='input_qa':
  d=H/'native'/TASK
  return m.verify_prepared(OWN,m.common.pin(d/'prepare.launch.json'),m.common.pin(d/'prepare.exit.json'))
 raise ValueError('INPUT_ONLY_NO_ORACLE_COMPUTE_OR_POST')
if __name__=='__main__':
 assert len(sys.argv)==3
 print(json.dumps(dispatch(*sys.argv[1:]),ensure_ascii=False))
