import os,sys,json
from daily6_recovery_context import *
phase=sys.argv[1];assert sys.argv[2:]==[str(OUT)]and phase in['preflight','compute','check']
if phase=='preflight':
 os.environ['PIPELINE_TASK_ID']=TASK;os.environ['PIPELINE_RUN_MODE']='fresh';runner,checker=bound();ref,body,carrier=runner.request(H/'REQUEST.json',pin(H/'REQUEST.json')['sha256'],OUT);runner.check_input_model(carrier,body);print('ORIGINAL_REAL_REQUEST_AND_INPUT_MODEL_PREFLIGHT_NO_FORMULA')
elif phase=='compute':print(json.dumps(produce(),ensure_ascii=False))
else:
 runner,checker=bound();assert os.environ['PIPELINE_TASK_ID']==TASK;result=Path(os.environ['PIPELINE_RECEIPT']);print(json.dumps(checker.compare(pin(H/'REQUEST.json'),pin(OLD/'EXPECTED_READY.json'),OUT,result)[1],ensure_ascii=False))
