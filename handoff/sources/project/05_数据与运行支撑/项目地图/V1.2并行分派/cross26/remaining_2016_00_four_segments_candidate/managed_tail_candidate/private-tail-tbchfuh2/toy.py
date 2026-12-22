import json, os, sys, time
fd, code = map(int,sys.argv[1:]); recv=os.fstat(fd)
print(json.dumps({'pid':os.getpid(),'ppid':os.getppid(),'device':recv.st_dev,'inode':recv.st_ino}),flush=True)
time.sleep(0.5); sys.exit(code)
