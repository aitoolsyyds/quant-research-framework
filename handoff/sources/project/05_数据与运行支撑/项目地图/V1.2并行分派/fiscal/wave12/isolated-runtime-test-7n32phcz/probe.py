import fcntl,json,os,sys
_, mode, phase, fd, _ = sys.argv
assert mode=="child"
f= int(fd)
fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
identity=os.fstat(f)
print(json.dumps({"role":phase,"pid":os.getpid(),"inode":identity.st_ino}),flush=True)
