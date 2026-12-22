import json,os
from pathlib import Path
Path(__file__).with_name('FIXTURE_RESULT.json').write_text(json.dumps(dict(pid=os.getpid(),fixture_only=True)))
