"""Keep the vetted C97 calculation body. Adapt only run directory, scope and accounting."""
from pathlib import Path
from hashlib import sha256
from difflib import unified_diff
import ast

H=Path(__file__).resolve().parent
C97=H.parent/'C_递归77桶00实际演算_v97'
old=(C97/'run.py').read_bytes()
assert sha256(old).hexdigest()=='503a9ecf4670c6dc4d38df649b7e9c7441567010f16c9d1a41ef6f2e22a4c9e4'
source=old.decode()
original=source[source.index('def real('):source.index("if __name__")]
s=original
def change(old,new):
    global s
    assert s.count(old)==1,old
    s=s.replace(old,new)
change('def real(c,resume=False):','def real(c,bucket_dir,authority,resume=False):')
a=s.index("    proof=json.loads")
b=s.index("    root.mkdir",a)
s=s[:a]+"""    root=bucket_dir/('checkpoint_recovery' if resume else 'run1')
"""+s[b:]
change("release=AUTH_SHA,code=proof['run_sha']","release=authority,code=c.worker_sha")
change("authority=AUTH_SHA,cache_inputs","authority=authority,cache_inputs")
assert s.count("H/'run1'")==1 and s.count("H/'run1/phase0_oracles.json'")==2
s=s.replace("H/'run1'", "bucket_dir/'run1'").replace("H/'run1/phase0_oracles.json'", "bucket_dir/'run1/phase0_oracles.json'")
change("len(opened)==12 and encoded==54817381","len(opened)==len(c.parts) and encoded==c.bucket['encoded_bytes_upper']")
change("body_opens=12,bytes=encoded","body_opens=len(opened),bytes=encoded")
change("sum(states.values())==4280","sum(states.values())==c.bucket['expected_keys']")
change("keys=4280,key_sha256=","keys=c.bucket['expected_keys'],key_sha256=")
change("native_count=40,components","native_count=len(c.ids),components")
change("dict(keys=4280,states","dict(keys=result['keys'],states")
s=s.replace('C97','C98')
header="""from collections import Counter
from datetime import datetime
from hashlib import sha256
import gzip,json,math,os,time

from basis import require,sha,wire,rss,disk,save,oracle

"""
ast.parse(header+s)
(H/'bucket_run.py').write_text(header+s)
(H/'C97_to_C98.diff').write_text(''.join(unified_diff(original.splitlines(keepends=True),s.splitlines(keepends=True),
           fromfile='C97 real()',tofile='C98 real()')))
