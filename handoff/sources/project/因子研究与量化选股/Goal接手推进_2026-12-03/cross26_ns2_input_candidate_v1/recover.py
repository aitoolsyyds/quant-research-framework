from pathlib import Path
import sys,json
import adapter as a
H=a.H;OWN=H/'scopes/2024/bucket_00';TASK='cross26.2024.bucket00.input'
if __name__=='__main__':
 assert sys.argv[1:]in [['prepare',TASK],['input_qa',TASK]],'2024_INPUT_ONLY'
 if sys.argv[1]=='prepare':result=a.prepare_inputs(OWN,permit_real=True)
 else:
  d=H/'native'/TASK;result=a.verify_prepared(OWN,a.pin(d/'prepare.launch.json'),a.pin(d/'prepare.exit.json'))
 print(json.dumps(result))
