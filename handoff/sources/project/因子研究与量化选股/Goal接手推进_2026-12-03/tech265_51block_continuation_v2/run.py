"""Wait for the exact active monthly owner, then reuse bounded native continuation."""
from pathlib import Path
import json,hashlib,sys,os,time,signal,fcntl,sqlite3,shutil
HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_resume_v1'))
import continue_once as base
base.HERE=HERE
snapshot=json.loads((HERE/'snapshot.json').read_text())

def preflight():
    for name,digest in snapshot.get('retry_source_code',{}).items():
        base.require(base.digest(HERE/name)==digest,'retry entry drift')
    for name,digest in snapshot['source_code'].items():
        base.require(base.digest(Path(name))==digest,'continuation source drift')
    base.require(base.digest(base.CONTROL)=='86447e51c47e43abeccd073d415bd89801636ab8cfda6c5e061b561ec1e4c644','exact adopted control')
    c=base.doc(base.CONTROL)
    state,limits,nodes,_=base.load_plan(base.pin(c['config']),base.pin(c['registry']),verify_inputs=False)
    node=nodes[base.ID]
    base.require(node['identity']==c['new_node_identity'] and limits['memory_budget_bytes']==9*base.GIB,'exact node')
    for ref in node['task']['inputs']:base.pin(ref)
    base.require(base.pin(c['release_file_expected']).read_bytes()==base.pin(c['template_exact_bytes']).read_bytes(),'adopted scope')
    out=Path(node['task']['outputs'][0]);base.require(str(out)==snapshot['output'] and not (out/'READY.json').exists(),'exact unfinished output')
    current={f.parent.name:base.digest(f) for f in out.glob('122988/block_*/COMMIT.json')}
    base.require(current==snapshot['commits'] and len(current)==51,'unchanged51 committed blocks')
    first=base.doc(PIPE/'tech265_capacity_checkpoint_wire_v2/PREFLIGHT.json')['original_commits']
    base.require(all(current[k]==v for k,v in first.items()),'original prefix retained')
    for filename in ['900101_compute.exit.json','900102_compute.exit.json','900103_compute.exit.json']:
        old=base.doc(PIPE/'tech265_capacity_checkpoint_wire_v2'/filename)
        base.require(base.process_identity(old['pid']) is None and base.process_identity(old['supervisor_pid']) is None,'old worker alive')
    failed=base.doc(PIPE/'tech265_capacity_checkpoint_wire_v2/TERMINAL.json')
    base.require(failed['status']=='NOT_PASSED' and 'operator stopped' in failed['issue'],'retain user pause terminal')
    with sqlite3.connect((state/'pipeline.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
        base.require(db.execute('select 1 from tasks where id=?',(base.ID,)).fetchone() is None,'no scheduler duplicate owner')
    base.require(shutil.disk_usage(HERE).free>=8*base.GIB+3*256*(1<<20),'disk reserve')
    return state,node,out,current

def main():
    for sig in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):signal.signal(sig,base.signal_stop)
    with (HERE/'standalone.lock').open('a') as lease:
        fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:
            wait=snapshot['wait_for'];expected=tuple(wait['identity'])
            base.write_marker(HERE/'WAITING.json',dict(pid=os.getpid(),wait_for=wait,status='WAITING_EXACT_HISTORY2_OWNER_EXIT',effects=False))
            while True:
                actual=base.process_identity(wait['pid'])
                if actual is None:break
                base.require(actual==expected,'waiting owner PID replaced; no unknown lifecycle adoption')
                time.sleep(10)
            base.require(wait['pid'] not in base.group_rss(),'History2 group still owns a production lane')
            month=base.doc(HERE.parent/'MONTH61_2018_2025_TERMINAL.json')
            base.require(len(month['results'])==8 and month['passed']==8,'monthly queue not complete; keep issue for controller')
            state,node,out,frozen=preflight()
            base.write_marker(HERE/'PREFLIGHT.json',dict(pid=os.getpid(),scope=base.ID,identity=node['identity'],committed_blocks=51,old_commits=frozen,sqlite_written=False))
            records=[]
            for attempt in range(900105,900108):
                rss=base.doc(state/'status.json')['resources']['reserved_rss_bytes']
                base.require(rss+base.GIB<=9*base.GIB,'joint memory budget')
                receipt=base.phase(state,node,'compute',attempt,lease.fileno(),12)
                r=base.doc(receipt.parent/'BOUNDARY_RESULT.json')
                base.require(r['old_commits_unchanged'] is True and r['raw_prepared_piece_opens']==0,'continuation proof')
                records.append(r)
                if r['root_ready']:break
            else:raise ValueError('annual not complete after bounded attempts')
            task=node['task'];argv=task['check_command'];check_node=node|{'task':task|{'check_command':[*argv[:3],str(HERE/'resume_entry.py'),*argv[4:]]}}
            receipt=base.phase(state,check_node,'check',900105,lease.fileno())
            identity=base.checked_receipt(receipt,node);counts=base.doc(receipt)['observed']['counts']
            base.require(counts['structure']['checked']==79632 and counts['numeric']['checked']==16,'annual check scope')
            base.require(all(base.digest(out/'122988'/k/'COMMIT.json')==v for k,v in frozen.items()),'old51 block drift')
            base.write_marker(HERE/'TERMINAL.json',dict(status='ANNUAL_NATIVE_CHECK_PASSED',receipt=str(receipt),result_identity=identity,counts=counts,continuations=records,sqlite_written=False,effects=False))
        except BaseException as e:
            base.write_marker(HERE/'TERMINAL.json',dict(status='NOT_PASSED',error=repr(e),sqlite_written=False,effects=False));raise

if __name__=='__main__':main()
