import json, os, sys
from pathlib import Path
role, fd, mode, marker = sys.argv[1:]
s = os.fstat(int(fd))
if role == "daily" and mode == "good":
    Path(marker).write_text(str(os.getpid()))
print(json.dumps({"role":role,"device":s.st_dev,"inode":s.st_ino}), flush=True)
