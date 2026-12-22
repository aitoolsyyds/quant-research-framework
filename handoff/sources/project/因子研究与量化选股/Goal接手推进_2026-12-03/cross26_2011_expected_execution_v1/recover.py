from pathlib import Path
import importlib.util,sys,json
H=Path(__file__).resolve().parent;P=H.parent/'cross26_remaining_years_preparation_v1';OWN=P/'2011/bucket_00';TASK='cross26.2011.bucket00.expected'
def module():
 s=importlib.util.spec_from_file_location('_frozen_cross26_expected_promotion',P/'entry.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def promote(task):
 assert task==TASK
 m=module();d=H/'native'/TASK;return m.promote_expected(OWN,m.common.pin(d/'expected.launch.json'),m.common.pin(d/'expected.exit.json'))
if __name__=='__main__':
 assert sys.argv[1:]==['promotion',TASK],'PROMOTION_ONLY'
 print(json.dumps(promote(TASK),ensure_ascii=False))
