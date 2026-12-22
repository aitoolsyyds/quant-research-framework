import json, os, sys
from pathlib import Path
path, phase, fail, fd, dev, inode = sys.argv[1:]
assert (os.fstat(int(fd)).st_dev, os.fstat(int(fd)).st_ino) == (int(dev), int(inode))
assert os.environ['OPENBLAS_NUM_THREADS'] == '2'
if fail == 'yes':
    raise SystemExit(9)
Path(path, 'RESULT.json').write_text(json.dumps({'phase':phase,'isolated':True,'pid':os.getpid()}))
