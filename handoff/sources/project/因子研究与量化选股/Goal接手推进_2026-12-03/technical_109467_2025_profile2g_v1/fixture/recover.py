import os,json
from pathlib import Path
Path(__file__).with_name('RESULT.json').write_text(json.dumps(dict(pid=os.getpid(),fixture_only=True)))
