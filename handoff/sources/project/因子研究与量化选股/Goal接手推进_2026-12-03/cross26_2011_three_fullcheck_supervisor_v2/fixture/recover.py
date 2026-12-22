from pathlib import Path
import sys,json,os
assert sys.argv[1:]==['check','SUPERVISOR_PATH_FIXTURE']
Path(__file__).with_name('RESULT.json').write_text(json.dumps(dict(pid=os.getpid(),argv=sys.argv)))
