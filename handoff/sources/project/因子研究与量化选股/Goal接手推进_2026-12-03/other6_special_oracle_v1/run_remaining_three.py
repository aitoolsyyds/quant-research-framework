from pathlib import Path
import subprocess,sys,json
HERE=Path(__file__).resolve().parent;done=[]
for task in ['other39-daily6.27.2025','other39-daily6.30.2024','other39-daily6.30.2025']:
 argv=[sys.executable,'-B',str(HERE/'run.py'),task]
 with (HERE/(task+'.supervisor.log')).open('x') as log:child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT);code=child.wait()
 (HERE/(task+'.supervisor.exit.json')).write_text(json.dumps(dict(pid=child.pid,argv=argv,native_exit=code,source='OWN_SUBPROCESS_WAIT',effects=False),indent=2));assert code==0,(task,code);done.append(task)
(HERE/'REMAINING_THREE_ORACLE_TERMINAL.json').write_text(json.dumps(dict(status='THREE_NATIVE_SPECIAL84_INDEPENDENT_ORACLES_PREPARED_NOT_PRODUCTION',tasks=done,effects=False),indent=2))
