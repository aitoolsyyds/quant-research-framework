"""Only real entry: missing adopted receipt fails before any Parquet payload access."""
import sys
sys.dont_write_bytecode=True
import argparse,json,hashlib,os,shutil
from pathlib import Path
from gate import preflight,sha
from spool import atomic_json
HERE=Path(__file__).resolve().parent

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--receipt',required=True);ap.add_argument('--receipt-sha256',required=True);ap.add_argument('--run-id',required=True);ap.add_argument('--resume',action='store_true');ap.add_argument('--monthly-only',action='store_true');a=ap.parse_args()
    approved=preflight(a.receipt,a.receipt_sha256) # must precede source/cache/pool hash/decode
    c=approved['contract'];c['policy']=approved['policy']
    if not a.run_id or any(x not in 'abcdefghijklmnopqrstuvwxyz0123456789_-'for x in a.run_id):raise ValueError('INVALID_RUN_ID')
    root=HERE/'runs'/a.run_id
    if root.exists()and not a.resume:raise ValueError('EXISTING_RUN_REQUIRES_EXPLICIT_RESUME')
    root.mkdir(parents=True,exist_ok=True)
    identity={'receipt_sha256':a.receipt_sha256,'contract_sha256':sha(HERE/'run_contract.json'),'policy':c['policy'],'monthly_only':a.monthly_only}
    if (root/'run_identity.json').exists():
        if json.loads((root/'run_identity.json').read_text())!=identity:raise ValueError('RESUME_IDENTITY_MISMATCH')
    else:atomic_json(root/'run_identity.json',identity)
    atomic_json(root/'preflight.json',approved)
    if shutil.disk_usage(root).free<c['budgets']['free_disk_precheck_bytes']:raise ValueError('FREE_DISK_CAP')
    import pyarrow as pa,pyarrow.parquet as pq
    from projection import Counted,Meter,project_all,rss_bytes
    from consumers import consume_monthly,consume_daily_beta
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    pool=c['target_pool'];poolpath=Path(pool['path'])
    # Small pinned pool hash is explicitly after preflight; no 1.2GB data hash.
    if sha(poolpath)!=pool['sha256']:raise ValueError('TARGET_POOL_PIN_DRIFT')
    meter=Meter(2097152,{'pool':2097152},used=poolpath.stat().st_size)
    with Counted(poolpath,meter,'pool')as f:t=pq.read_table(f,columns=['permaticker'],use_threads=False)
    targets=t['permaticker'].to_pylist()
    if len(targets)!=2590 or len(set(targets))!=2590 or any(type(x)is not int for x in targets):raise ValueError('TARGET_SCOPE_MISMATCH')
    plan=json.loads((HERE/'strict_footer_plan.json').read_text())
    if a.monthly_only:plan=dict(plan,parts=[p for p in plan['parts']if p['kind']=='monthly'])
    projection=project_all(plan,root,targets,c,initial_used=meter.total)
    result=consume_monthly(root,projection,targets,c)
    if not a.monthly_only:result.update(consume_daily_beta(root,projection,targets,c))
    if rss_bytes()>c['budgets']['RSS_bytes']:raise ValueError('RSS_CAP')
    result.update(status='COMPLETE_NATIVE_NUMERIC_PENDING_INDEPENDENT_ACCEPTANCE',RSS_bytes=rss_bytes(),source_projected_read_bytes=projection['actual_read_bytes'],target_pool_read_bytes=meter.total,source_original_reads=0,large_source_hashes=0,policy=c['policy'])
    atomic_json(root/'result.json',result);print(json.dumps(result),flush=True)
if __name__=='__main__':
    try:main()
    except BaseException as e:print(type(e).__name__,str(e),file=sys.stderr,flush=True);raise
