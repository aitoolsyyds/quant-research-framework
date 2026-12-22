import json, os, pathlib, sys
assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
mode, *args = sys.argv[1:]
assert mode in {'run', 'child'}
if mode == 'child':
    phase, fd, stage = args
    assert phase in {'compute', 'check'} and os.fstat(int(fd)).st_size == 19
    receipt = {'pid':os.getpid(), 'at':'2026-12-09T05:00:01+00:00','ppid':os.getppid(), 'pgid':os.getpgid(0),
               'start_identity':'private-isolated-argv-fixture', 'staged_sha256':stage,
               'inherited_lock_inode':os.fstat(int(fd)).st_ino, 'inherited_lock_device':os.fstat(int(fd)).st_dev}
    pathlib.Path(__file__).with_name(phase + '.identity.json').write_text(json.dumps(receipt))
print(json.dumps({'isolated':sys.flags.isolated,'dont_write_bytecode':sys.flags.dont_write_bytecode,'mode':mode,'pid':os.getpid()}))
