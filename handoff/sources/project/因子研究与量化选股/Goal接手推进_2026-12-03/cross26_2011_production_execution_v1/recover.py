from pathlib import Path
import importlib.util,json,sys
H=Path(__file__).resolve().parent;P=H.parent/'cross26_remaining_years_preparation_v1';OWN=P/'2011/bucket_00';TASK='cross26.2011.bucket00.production'
def module():
 s=importlib.util.spec_from_file_location('_frozen_cross26_year_production',P/'entry.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def dispatch(kind,task):
 assert task==TASK
 m=module()
 if kind=='compute':return m.compute(OWN)
 if kind=='check':return m.check_stream(OWN,m.common.pin(H/'native'/TASK/'compute.exit.json'))
 raise ValueError('COMPUTE_CHECK_ONLY')
if __name__=='__main__':
 assert len(sys.argv)==3
 print(json.dumps(dispatch(*sys.argv[1:]),ensure_ascii=False))
