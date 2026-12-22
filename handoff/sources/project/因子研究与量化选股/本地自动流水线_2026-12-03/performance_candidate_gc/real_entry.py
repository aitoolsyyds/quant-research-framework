"""Run the versioned real A/B workload when explicitly adopted for an isolated session."""
import argparse
import json
from pathlib import Path

from benchmark import HERE, digest, need, run
from real_workload import build


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--inspect-scope',action='store_true')
    mode.add_argument('--run',action='store_true')
    parser.add_argument('prespecified_sha256')
    parser.add_argument('out',type=Path,nargs='?')
    args=parser.parse_args()
    p=HERE/'REAL_SCOPE_PRESPECIFIED.json'
    need(digest(p)==args.prespecified_sha256,'FROZEN_BENCHMARK_SCOPE')
    scope=json.loads(p.read_bytes())
    if args.inspect_scope:
        need(args.out is None,'INSPECT_DOES_NOT_WRITE')
        print(json.dumps({k:scope[k] for k in ('status','full_keys','independent_samples',
                                                'real_benchmark_started','effects')}))
        return
    need(args.out is not None and args.out.parent==HERE and args.out.name.startswith('real-')
         and args.out.resolve()==args.out and not args.out.exists(),'EXCLUSIVE_REAL_BENCH_OUTPUT')
    work=build(scope,args.out)
    run(work,args.out)


if __name__=='__main__':
    main()
