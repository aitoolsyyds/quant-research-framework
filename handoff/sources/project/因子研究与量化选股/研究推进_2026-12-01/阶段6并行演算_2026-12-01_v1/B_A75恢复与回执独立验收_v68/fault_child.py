"""Pause a native artificial child at the sidecar marker boundary."""
import json,os,signal,sys
from pathlib import Path

import thinrunner as runner

root=Path(sys.argv[1]).resolve()
original=runner.save

def pause_before_marker(path,item):
    if path.parent==root/'native_coordinates' and path.suffix=='.json':
        assert path.with_suffix('.parquet').is_file() and not path.exists()
        print(json.dumps(dict(marker=str(path),pid=os.getpid(),origin='ARTIFICIAL_NATIVE_SHAPE')),flush=True)
        signal.pause()
        raise RuntimeError('test child resumed without SIGKILL')
    original(path,item)

runner.save=pause_before_marker
sys.argv=['thinrunner.py','--artificial','--run-dir',str(root),'--phase','H1']
runner.main()
