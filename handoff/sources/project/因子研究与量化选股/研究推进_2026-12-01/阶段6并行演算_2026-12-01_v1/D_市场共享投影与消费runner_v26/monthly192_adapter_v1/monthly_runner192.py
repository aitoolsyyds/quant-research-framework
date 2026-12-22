"""Active monthly-only runner. Full daily/Beta runner remains unadopted."""
import sys
sys.dont_write_bytecode=True
import argparse,json,time,os,signal,hashlib
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from collections import Counter
from gate import sha
from spool import atomic_json
from io_ledger import Ledger
ADAPTER=Path(__file__).resolve().parent
HERE=ADAPTER.parent

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--receipt',required=True);ap.add_argument('--receipt-sha256',required=True);ap.add_argument('--code-ready-sha256',required=True);ap.add_argument('--adapter-ready-sha256',required=True);ap.add_argument('--run-id',required=True);ap.add_argument('--resume',action='store_true');ap.add_argument('--preflight-only',action='store_true');a=ap.parse_args()
    if not a.run_id or any(x not in 'abcdefghijklmnopqrstuvwxyz0123456789_-'for x in a.run_id):raise ValueError('INVALID_RUN_ID')
    c=json.loads((HERE/'monthly_contract.json').read_text());bootstrap_bytes=(HERE/'monthly_contract.json').stat().st_size;c['budgets']['total_input_and_checkpoint_IO_cap']=201326592;root=ADAPTER/'runs'/a.run_id
    if root.exists()and not a.resume:raise ValueError('RUN_ALREADY_EXISTS_NO_AUTOREPLAY')
    root.mkdir(parents=True,exist_ok=True);start=time.monotonic()
    whitelist=[x['path']for x in c['exact_monthly_whitelist']]+[c['target_pool']['path']]
    ledger=Ledger(c['budgets']['total_input_and_checkpoint_IO_cap'],HERE.parents[3],whitelist,root)
    ledger.charge(str((HERE/'monthly_contract.json').resolve()),bootstrap_bytes,'read')
    def timeout(*_):raise TimeoutError('MONTHLY_600S_CAP_STOP_AT_CURRENT_CHECKPOINT_NO_AUTO_SOURCE_REPLAY')
    signal.signal(signal.SIGALRM,timeout);signal.alarm(600)
    result=None;exitcode=1
    try:
        with ledger:
            from budget_gate import verify_adapter
            budget=verify_adapter(a.adapter_ready_sha256)
            from monthly_gate import preflight_monthly
            approved=preflight_monthly(a.receipt,a.receipt_sha256,a.code_ready_sha256)
            identity={'receipt_sha256':a.receipt_sha256,'CODE_READY_sha256':a.code_ready_sha256,'mode':'MONTHLY_ONLY_192MIB','supplement_sha256':budget['authority']['sha256'],'adapter_CODE_READY_sha256':a.adapter_ready_sha256}
            if (root/'run_identity.json').exists()and json.loads((root/'run_identity.json').read_text())!=identity:raise ValueError('RESUME_IDENTITY_DRIFT')
            atomic_json(root/'run_identity.json',identity)
            atomic_json(root/'preflight.json',{k:v for k,v in approved.items()if k not in ['plan','contract']})
            atomic_json(root/'budget_adoption.json',budget)
            if a.preflight_only:
                result={'status':'ACTUAL_STAGE5_PREFLIGHT_ONLY_NO_PAYLOAD','elapsed':time.monotonic()-start,'PID':os.getpid()};exitcode=0
            else:
                ledger.authorized=True
                import pyarrow as pa,pyarrow.parquet as pq
                from projection import Counted,Meter,project_all,rss_bytes
                from consumers import consume_monthly
                from status_policy import STRICT
                pa.set_cpu_count(2);pa.set_io_thread_count(2)
                pool=c['target_pool']
                if sha(pool['path'])!=pool['sha256']:raise ValueError('TARGET_POOL_PIN_DRIFT')
                meter=Meter(2097152,{'pool':2097152},used=Path(pool['path']).stat().st_size)
                with Counted(pool['path'],meter,'pool')as f:t=pq.read_table(f,columns=['permaticker'],use_threads=False)
                targets=t['permaticker'].to_pylist()
                if len(targets)!=2590 or len(set(targets))!=2590 or any(type(n)is not int for n in targets):raise ValueError('POOL_KEYS_REJECT')
                broad=json.loads((HERE/'run_contract.json').read_text());caps=broad['budgets'];caps.update(global_actual_input_bytes_cap=c['budgets']['total_input_and_checkpoint_IO_cap'],RSS_bytes=c['budgets']['RSS_cap'],active_input_Arrow_budget=c['budgets']['active_input_Arrow_cap'],target_history_Arrow_bytes_cap=c['budgets']['target_history_cap'],external_spill_cap_bytes=c['budgets']['spill_cap'],output_cap_bytes=c['budgets']['output_cap']);broad['policy']=STRICT
                projection=project_all(approved['plan'],root,targets,broad,initial_used=meter.total)
                result=consume_monthly(root,projection,targets,broad)
                for name,n in [('age',2590),('age_diagnostics',3),('fam',2590)]:
                    data=json.loads((root/(name+'.json')).read_text())
                    if len(data)!=n or len({r['permaticker']for r in data})!=n:raise ValueError('OUTPUT_KEY_LOSS:'+name)
                    if name!='age_diagnostics'and set(r['permaticker']for r in data)!=set(targets):raise ValueError('OUTPUT_POOL_MISMATCH')
                    result[name+'_states']=dict(Counter(r['status']for r in data))
                    # Uniform handoff Parquet, full detailed dependencies stay in JSON.
                    schema=pa.schema([('source_id',pa.string()),('permaticker',pa.int64()),('month',pa.string()),('definition_version',pa.string()),('raw_value',pa.float64()),('status',pa.string()),('decision_at',pa.string()),('assumed_available_at',pa.string()),('actual_available_at',pa.timestamp('ns',tz='UTC')),('actual_published_at',pa.timestamp('ns',tz='UTC')),('lane',pa.string())])
                    rows=[{'source_id':r['source_id'],'permaticker':r['permaticker'],'month':r['month'],'definition_version':r['version'],'raw_value':r['value'],'status':r['status'],'decision_at':broad['target']['decision_at'],'assumed_available_at':r.get('latest_input_assumed_available_at',r.get('assumed_available_at')),'actual_available_at':None,'actual_published_at':None,'lane':name}for r in data]
                    with (root/(name+'.parquet')).open('wb')as out:pq.write_table(pa.Table.from_pylist(rows,schema=schema),out,compression='zstd')
                if rss_bytes()>c['budgets']['RSS_cap']:raise ValueError('RSS_CAP')
                if sum(x.stat().st_size for x in root.rglob('*')if x.is_file())>c['budgets']['output_cap']+c['budgets']['spill_cap']:raise ValueError('OUTPUT_SPILL_CAP')
                result.update(status='COMPLETE_MONTHLY_NATIVE_NUMERIC_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),elapsed=time.monotonic()-start,max_RSS_bytes=rss_bytes(),monthly_RG_reads=64,decoded_monthly_rows=projection['physical_rows'],projected_read_bytes=projection['actual_read_bytes']-meter.total,target_pool_read_bytes=meter.total,daily_column_pages=0,original_source_reads=0,Beta_computed=False,coverage_increment=0,threads=2,total_logical_IO_cap=201326592,old_preflight_phase_IO=87625232)
                exitcode=0
            atomic_json(root/'result.json',result)
    except BaseException as e:
        # Preserve exact stage/intents; failure logging outside exhausted ledger.
        atomic_json(root/'FAILED_RETAINED.json',{'error':repr(e),'PID':os.getpid(),'elapsed':time.monotonic()-start,'automatic_replay':False});raise
    finally:
        signal.alarm(0)
        report=ledger.report();report['old_preflight_separate_phase_bytes']=87625232;report['cumulative_old_and_this_phase_bytes']=87625232+report['logical_file_transfer_bytes'];atomic_json(root/'io_ledger.json',report)
        atomic_json(root/'exit.json',{'exit_code':exitcode,'PID':os.getpid(),'elapsed':time.monotonic()-start})
    print(json.dumps(result,ensure_ascii=False),flush=True)
if __name__=='__main__':main()
