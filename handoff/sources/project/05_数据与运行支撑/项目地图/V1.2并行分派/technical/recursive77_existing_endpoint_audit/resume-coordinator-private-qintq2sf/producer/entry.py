import os,sys,time
dev, ino = 16777232, 117227183
def same_fd(fd):
    try: st = os.fstat(fd)
    except OSError: return False
    return (st.st_dev,st.st_ino)==(dev,ino)
assert any(same_fd(fd) for fd in range(3,64))
time.sleep(.2)
raise SystemExit(0 if sys.argv[-1]=='5' else 13)
