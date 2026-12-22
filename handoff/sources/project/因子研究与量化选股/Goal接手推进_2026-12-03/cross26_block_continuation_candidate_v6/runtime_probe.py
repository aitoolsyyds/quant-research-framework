"""Native interpreter identity probe only; no factor/quote imports."""
import json,os,sys
from runtime_binding import snapshot
print(json.dumps(dict(pid=os.getpid(),orig_argv=sys.orig_argv,snapshot=snapshot()),ensure_ascii=False))
