"""Public replay with a guard on all real prepared input path opens."""
import json
from pathlib import Path
import sys

import pyarrow as pa

import test_public as test


def main():
    out=Path(sys.argv[1]).resolve()
    out.mkdir()
    plan=test.setup().plan
    paths={plan['reference_snapshot']['path']}
    paths.update(f['path'] for part in plan['prepared_reads']['parts'] for f in part['files'].values())
    attempted=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)):
            path=Path(args[0]) if isinstance(args[0],str) else Path(args[0].decode())
            if str(path.resolve()) in paths:
                attempted.append(str(path))
                raise RuntimeError('D94 public replay attempted an exact real prepared input')
    sys.addaudithook(audit)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    test.H=out
    test.main()
    (out/'io_checks.json').write_text(json.dumps(dict(watched_real_prepared_paths=len(paths),
        python_open_attempts=attempted,arrow_threads=pa.cpu_count(),arrow_io_threads=pa.io_thread_count()))+'\n')


if __name__=='__main__':
    main()
