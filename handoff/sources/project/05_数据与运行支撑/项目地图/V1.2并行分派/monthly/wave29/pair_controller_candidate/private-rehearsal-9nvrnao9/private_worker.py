import fcntl, json, os, pathlib, sys, time
path, role, fd, mode = sys.argv[1:]
folder = pathlib.Path(path)
held = os.fstat(int(fd))
fcntl.flock(int(fd), fcntl.LOCK_EX | fcntl.LOCK_NB)
if role == 'daily' and mode == 'prep_failed':
    raise SystemExit(12)
if role == 'daily':
    (folder / 'synthetic_ready').write_text(str(os.getpid()))
    time.sleep(.2)
if role == 'month' and mode == 'month_failed':
    raise SystemExit(19)
(folder / (role + '.only')).write_text(json.dumps({'role':role,'device':held.st_dev,'inode':held.st_ino}))
