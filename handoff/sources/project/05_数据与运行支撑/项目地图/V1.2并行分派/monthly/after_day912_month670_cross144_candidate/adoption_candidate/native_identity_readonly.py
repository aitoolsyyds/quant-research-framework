"""Ask the unchanged original installed runtime for a process identity in a fresh process."""
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import adopt


def audit(event,args):
    if event.startswith("socket.") or event in {"fcntl.flock","fcntl.lockf"}:
        raise PermissionError("READONLY_IDENTITY_PROBE")
    if event=="open" and not isinstance(args[0],int):
        path=Path(os.fsdecode(args[0])).resolve()
        if path.suffix==".lock" or args[2] & (os.O_CREAT|os.O_WRONLY|os.O_RDWR|os.O_TRUNC|os.O_APPEND):
            raise PermissionError("READONLY_IDENTITY_WITHOUT_LOCK")


if __name__=="__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv)==2
    pid=int(sys.argv[1])
    assert pid>1
    sys.addaudithook(audit)
    print(json.dumps({"requested_pid":pid,"identity":adopt.original_post_identity(pid)}))
