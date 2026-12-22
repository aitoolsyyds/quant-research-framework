"""Build the compact shared 64-bucket selection index after a specific release."""
import argparse
import io
import json
import os
from pathlib import Path
import shutil

from market_prepare import H, ROOT, MIB, read_bound, pool_geometry, need, rss, sha


def compile_index(np, axes, nodes, roster_sha256, nodes_sha256, *, origin):
    need(origin in ('REAL','ARTIFICIAL'),'GEOMETRY_ORIGIN')
    buckets={}
    for i in range(64):
        natives,month,bounds,anchors=pool_geometry(np,nodes,axes,i)
        need(all(n%64==i for n in natives) and month<=natives,'BUCKET_NATIVE_AXIS')
        buckets[str(i)]=dict(candidate_ids=sorted(natives),monthly_reference_union=sorted(month),
           daily_bounds=[[s.isoformat(),e.isoformat(),sorted(ids)] for s,e,ids in bounds],
           monthly_reference_by_anchor={a:sorted(ids) for a,ids in sorted(anchors.items())})
    need(sum(len(b['candidate_ids']) for b in buckets.values())==21052,'FULL_D66_AXES_NOT_REDUCED')
    return dict(status='D66_BUCKET_GEOMETRY_INPUT_ONLY',origin=origin,roster_sha256=roster_sha256,
                nodes_sha256=nodes_sha256,buckets=buckets)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--release-sha256',required=True)
    a=p.parse_args()
    ctl=ROOT.parents[1]/'中控/新中控接手_2026-12-01'
    position=a.out.resolve()
    need(position.parent==H and not position.exists() and a.release.resolve().parent==ctl,'RELEASE_PATH_AND_OUTPUT')
    token=a.release.read_bytes()
    need(sha(token)==a.release_sha256,'RELEASE_SHA')
    auth=json.loads(token)
    readset=(H/'readset.json').read_bytes()
    plan=json.loads(readset)
    need(auth.get('status')=='D67_D66_GEOMETRY_INPUT_ONLY_RELEASED'
         and auth.get('readset_sha256')==sha(readset)
         and auth.get('roster_bytes')==plan['roster']['bytes']
         and auth.get('roster_sha256')==plan['roster']['sha256'],'NO_EXACT_D66_RELEASE')
    need(shutil.disk_usage(H).free>=8*1024*MIB,'DISK_RESERVE')
    for var in ('OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS'):
        os.environ[var]='2'
    import numpy as np
    ledger=[]
    position.mkdir()
    report=dict(pid=os.getpid(),status='FAILED_OR_PARTIAL',factor_calls=0)
    try:
        nodes=json.loads(read_bound(plan['pins']['nodes'],ledger,'control'))
        raw=read_bound(plan['roster'],ledger,'roster')
        with np.load(io.BytesIO(raw),allow_pickle=False) as archive:
            axes={k:archive[k] for k in ('native','date','state')}
        geometry=compile_index(np,axes,nodes,plan['roster']['sha256'],plan['pins']['nodes']['sha256'],origin='REAL')
        encoded=(json.dumps(geometry,ensure_ascii=False,separators=(',',':'))+'\n').encode()
        need(len(encoded)+65536<32*MIB and rss()<1024*MIB,'GEOMETRY_OUTPUT_OR_RSS_CAP')
        with (position/'geometry.json').open('xb') as f:
            f.write(encoded)
        report.update(status='GEOMETRY_COMPLETE_INPUT_ONLY_PENDING_QA',geometry_bytes=len(encoded),
                       geometry_sha256=sha(encoded),exact_buckets=len(geometry['buckets']),actual_exit=0)
    except BaseException as error:
        report.update(error=repr(error),actual_exit=1)
        raise
    finally:
        report.update(ledger=ledger,rss=rss())
        with (position/'receipt.json').open('x') as f:
            json.dump(report,f,ensure_ascii=False,indent=2);f.write('\n')
        print(json.dumps(report,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
