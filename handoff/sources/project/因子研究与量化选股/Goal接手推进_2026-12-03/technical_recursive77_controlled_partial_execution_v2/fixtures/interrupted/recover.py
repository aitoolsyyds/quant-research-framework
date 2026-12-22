from pathlib import Path
import os,json,sys,time
time.sleep(2)
Path(__file__).with_name('FIXTURE_RESULT.json').write_text(json.dumps(dict(pid=os.getpid(),fixture_only=True)))
