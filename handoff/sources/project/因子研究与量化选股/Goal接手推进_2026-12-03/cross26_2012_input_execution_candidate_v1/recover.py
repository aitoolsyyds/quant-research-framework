"""Original factory/prepare/array-QA only; no oracle/factor/post."""
from pathlib import Path
import importlib.util,json,sys
H=Path(__file__).absolute().parent;P=H.parent/'cross26_remaining_years_preparation_v1';OWN=P/'2012/bucket_00';TASK='cross26.2012.bucket00.input'
def load(path,name):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def dispatch(kind,task):
 assert task==TASK,'EXACT2012_BUCKET00_INPUT_TASK'
 if kind=='metadata':
  assert not OWN.exists(),'NO_METADATA_OVERWRITE';sys.path.insert(0,str(P));factory=load(P/'scope_factory.py','_original_2012_scope_factory');return {'owner':str(factory.materialize_scope('2012',0,OWN)),'status':'ORIGINAL_FACTORY_METADATA_ONLY_NOT_INPUT_PASS'}
 m=load(P/'entry.py','_original2012_input_entry');m.context(OWN)
 if kind=='prepare':return m.prepare_inputs(OWN,permit_real=True)
 if kind=='input_qa':
  d=H/'native'/TASK;return m.verify_prepared(OWN,m.common.pin(d/'prepare.launch.json'),m.common.pin(d/'prepare.exit.json'))
 raise ValueError('INPUT_ONLY_NO_ORACLE_FACTOR_POST')
if __name__=='__main__':
 assert len(sys.argv)==3;print(json.dumps(dispatch(*sys.argv[1:]),ensure_ascii=False))
