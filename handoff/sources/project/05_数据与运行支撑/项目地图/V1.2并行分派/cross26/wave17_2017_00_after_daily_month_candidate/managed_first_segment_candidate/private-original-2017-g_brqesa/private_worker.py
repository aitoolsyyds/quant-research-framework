import json, os, sys, time
fd, status = map(int, sys.argv[1:]); st = os.fstat(fd)
print(json.dumps(dict(pid=os.getpid(), parent=os.getppid(), device=st.st_dev, inode=st.st_ino)), flush=True)
time.sleep(.5); raise SystemExit(status)
