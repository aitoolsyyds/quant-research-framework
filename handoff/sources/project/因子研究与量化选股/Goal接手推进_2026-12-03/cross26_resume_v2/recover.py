from pathlib import Path
import json,sys
HERE=Path(__file__).resolve().parent
import resume
if __name__=='__main__':
 phase,task=sys.argv[1:];assert task=='cross26.44.2010.resume_v2'
 release=json.loads((HERE/'EXECUTION_RELEASE.json').read_text())
 for ref in release['pins']:resume.checked(ref)
 if phase=='compute':result=resume.compute()
 elif phase=='check':result=resume.check(resume.pin(HERE/'native'/task/'compute.exit.json'))
 else:raise ValueError(phase)
 print(json.dumps(result,ensure_ascii=False))
