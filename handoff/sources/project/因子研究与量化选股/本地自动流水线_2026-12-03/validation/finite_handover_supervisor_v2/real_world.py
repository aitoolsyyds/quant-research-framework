"""Exact local runtime_multifamily_v2 binding for the finite rehearsal."""
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import time

from supervisor import require

HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[1]
V2=PIPE/'runtime_multifamily_v2'
OWNER=PIPE/'runtime/state'
CTL=PIPE.parent/'中控/新中控接手_2026-12-01'
TARGET='fiscal162cp.201210.201211'
PERIODS=('201210','201211')
BINDING_SHA='6333e6e22a67ad7b05886d8fd141e1fc7a7320385583ba7f0cac169be9a5b7c4'
READY_SHA='7e4c4ce5140e6ea8ebd9be760101217f43640858d42a4d2c46821f9ed52fd993'
OLD_OWNER={'pid':38183,'pgid':38183,'start_identity':'50cdb642adcd7bab5a37bd303b6435820494c4e628a5a7de89ed56172d6eb62c'}
GIB=1<<30
MIB=1<<20
FILES={'facts','envelopes','leaves','refs','versions','leaf_paths','version_paths'}

sys.path.insert(0,str(PIPE/'validation/automatic_stage_acceptance_v1'))
from evidence import doc, file_id, load, native, safe
sys.path.pop(0)


def verify_frozen_members(root, refs, reason):
    """Check canonical regular-file identity, declared byte count and exact bytes."""
    seen=set()
    for ref in refs:
        path=Path(ref['path'])
        message=f'{reason}:{path.name}'
        require(path.is_absolute() and path.parent==root and path not in seen
                and path.resolve()==path and path.is_file(),message)
        seen.add(path)
        before=path.stat()
        require(type(ref['bytes']) is int and before.st_size==ref['bytes'],message)
        with path.open('rb') as stream:
            require(file_id(os.fstat(stream.fileno()))==file_id(before),message)
            content=stream.read(ref['bytes']+1)
            end=os.fstat(stream.fileno())
        require(len(content)==ref['bytes'] and sha256(content).hexdigest()==ref['sha256']
                and file_id(before)==file_id(end)==file_id(path.stat()),message)
    require(bool(seen),reason+':EMPTY_MANIFEST')


class NativeChild:
    def __init__(self, argv, log, identity):
        self.argv=argv
        self.log=log
        with log.open('xb') as stream:
            self.child=subprocess.Popen(argv,shell=False,stdin=subprocess.DEVNULL,stdout=stream,
                                        stderr=subprocess.STDOUT,start_new_session=True)
        self.pid=self.child.pid
        for _ in range(30):
            t=identity(self.pid)
            if t is not None or self.child.poll() is not None:
                break
            time.sleep(0.02)
        require(t is not None and t[0]==self.pid,
                'SPAWNED_SCHEDULER_IDENTITY_UNAVAILABLE:'+str(self.child.poll()))
        self.identity=dict(pid=self.pid,pgid=t[0],start_identity=t[1])

    def poll(self):
        require(self.log.stat().st_size<=2*MIB,'BOUNDED_SCHEDULER_LOG')
        return self.child.poll()

    def wait(self, deadline):
        require(time.monotonic()<deadline,'SCHEDULER_NATIVE_WAIT_TIMEOUT')
        code=self.child.wait(timeout=max(0,deadline-time.monotonic()))
        self.poll()
        return code


class Real:
    is_real=True
    target=TARGET
    threshold=1
    full_buckets=128
    old_owner=OLD_OWNER

    def __init__(self):
        self.old=load()
        self.core=self.old['core']
        self.old_nodes=self.old['nodes']
        self.old_ids={k:n['identity'] for k,n in self.old_nodes.items()}
        ready,self.ready_pin=doc(V2/'MULTIFAMILY_V2_READY.json',{'sha256':READY_SHA})
        self.active,self.binding=doc(V2/'binding.json',ready['binding'])
        manifest,self.bundle_manifest=doc(ready['manifest']['path'],ready['manifest'])
        require(self.binding['sha256']==BINDING_SHA and self.active['active_state_dir']==str(OWNER)
                and self.active['efficacy_authorized'] is False and self.active['real_code_started'] is False
                and ready['configured_tasks']==13 and ready['full_pipeline_accepted'] is False
                and manifest['efficacy_started'] is False,'FROZEN_HANDOVER_BUNDLE_SCOPE')
        self.bundle_members=tuple(manifest['members'])
        require(len(self.bundle_members)==manifest['count']==20,'FROZEN_V2_MEMBER_COUNT')
        self.supervisor_manifest=None
        self.supervisor_members=()
        self.verify_frozen_code()
        config,registry=self.active['config'],self.active['registry']
        doc(config['path'],config)
        doc(registry['path'],registry)
        root,limits,self.nodes,self.versions=self.core.load_plan(Path(config['path']),Path(registry['path']),
                                                              verify_inputs=False)
        require(root==OWNER and len(self.nodes)==13 and all(self.nodes[k]==n for k,n in self.old_nodes.items())
                and (limits['production_slots'],limits['comparison_slots'],limits['memory_budget_bytes'],
                     limits['min_free_disk_bytes'])==(2,1,9*GIB,8*GIB),'EXACT_SAME_LEDGER_AND_RESOURCE_SCOPE')
        self.new_ids={k:n['identity'] for k,n in self.nodes.items()}
        target=self.nodes[TARGET]
        self.out=Path(target['task']['outputs'][0])
        require(self.out==V2/'outputs'/TARGET and target['task']['resume_policy']=='checkpoint'
                and target['work_resource']['rss_bytes']==4*GIB and target['work_resource']['threads']==2,
                'EXACT_ONE_CHECKPOINT_TARGET')
        self.preflight_doc,_=doc(self.active['fiscal_preflight']['path'],self.active['fiscal_preflight'])
        require(self.preflight_doc['periods']==list(PERIODS) and self.preflight_doc['full_bucket_count']==128
                and sum(r['full_keys'] for r in self.preflight_doc['expected'])==739368
                and sum(r['sample_keys'] for r in self.preflight_doc['expected'])==5832,'EXACT_FISCAL_SCOPE')
        self.scope=dict(bundle=self.binding,old_task_ids=self.old_ids,next_tasks=self.new_ids,
            target=TARGET,target_output=str(self.out),storage_cap=target['work_resource']['output_bytes'],
            threshold=1,expected_full_keys=739368,expected_samples=5832,resource_limits=limits)
        self.entry=[str(PIPE.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(V2/'pipeline.py')]

    def process(self,pid):
        return self.core.process_identity(pid)

    def adopt_supervisor_code(self,pin,members):
        names={str(HERE/name) for name in ('entry.py','real_world.py','supervisor.py')}
        require(pin['path']==str(HERE/'delivery_manifest.json')
                and len(members)==len(names) and {ref['path'] for ref in members}==names,
                'EXACT_ADOPTED_SUPERVISOR_CODE_FILES')
        self.supervisor_manifest=pin
        self.supervisor_members=tuple(members)
        self.verify_frozen_code()

    def verify_frozen_code(self):
        doc(self.bundle_manifest['path'],self.bundle_manifest)
        verify_frozen_members(V2,self.bundle_members,'FROZEN_V2_MEMBER_DRIFT')
        if self.supervisor_manifest is not None:
            doc(self.supervisor_manifest['path'],self.supervisor_manifest)
            verify_frozen_members(HERE,self.supervisor_members,'SUPERVISOR_CODE_DRIFT')

    def preflight(self):
        self.verify_frozen_code()
        doc(self.binding['path'],self.binding)
        for pin in self.active['deferred_inputs']:
            doc(pin['path'],pin)
        config,registry=self.active['config'],self.active['registry']
        doc(config['path'],config)
        doc(registry['path'],registry)
        root,limits,nodes,_=self.core.load_plan(Path(config['path']),Path(registry['path']),verify_inputs=True)
        require(root==OWNER and nodes==self.nodes and limits==self.scope['resource_limits'] and
                shutil.disk_usage(OWNER).free>=8*GIB,'LIVE_SCOPE_RESOURCE_OR_FILE_DRIFT')

    def sleep(self):
        time.sleep(2)

    def snapshot(self):
        path=safe(OWNER/'pipeline.sqlite3')
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
            db.execute('PRAGMA query_only=ON')
            db.row_factory=sqlite3.Row
            db.execute('BEGIN')
            rows=self.core.state.records(db)
            owner=self.core.state.read_owner(db)
            paused=self.core.state.is_paused(db)
            generation=self.core.state.pause_generation(db)
        return dict(rows=rows,owner=owner,paused=paused,generation=generation)

    def idle_lock(self):
        try:
            with self.core.state.conductor(OWNER),self.core.state.owner(OWNER):
                return True
        except self.core.ContractError as e:
            if str(e) in {'STARTUP_OR_RECOVERY_IN_PROGRESS','SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK'}:
                return False
            raise

    def passed_proofs(self,rows,ids):
        all_proofs={}
        require(set(rows)==set(ids) and all(r['state']=='passed' for r in rows.values()),'NATIVE_SUCCESS_SET')
        for key,row in rows.items():
            commands=self.old_nodes[key]['task']
            _,compute=native(OWNER,key,row,'compute',commands['command'],self.core)
            _,check=native(OWNER,key,row,'check',commands['check_command'],self.core)
            all_proofs[key]=dict(compute=compute,check=check,result_identity=row['result_identity'])
        return all_proofs

    def argv(self,action):
        require(action in {'run','pause','resume'},'NO_OTHER_SCHEDULER_CONTROL_ACTION')
        return [*self.entry,action,'--adopt-bundle-sha256',BINDING_SHA]

    def launch(self,action,dest):
        if action=='run':
            status,_=doc(OWNER/'status.json')
            require(status['versions']['config_sha256']==self.old['versions']['config_sha256']
                    and status['counts']['passed']==status['counts']['total']==9
                    and status['active_tasks']==[] and status['pending_queue_total']==0
                    and not self.out.exists(),'ORIGINAL_QUEUE_PROJECTION_OR_NEW_OUTPUT_CONFLICT')
        self.verify_frozen_code()
        return NativeChild(self.argv(action),dest/(action+'.log'),self.process)

    def pause(self,dest,first,gated):
        argv=self.argv('pause')
        log=dest/'pause.log'
        # Prevent a competing startup from acquiring ownership between the
        # final safe-gate check and this native pause command.
        with self.core.state.conductor(OWNER):
            self.verify_frozen_code()
            current=self.snapshot()
            require(current==gated and current['owner']==first.identity and first.poll() is None
                    and self.worker_live(current['rows'][TARGET]),'PAUSE_OWNER_OR_TASK_CHANGED')
            with log.open('xb') as stream:
                result=subprocess.run(argv,shell=False,stdin=subprocess.DEVNULL,stdout=stream,
                                      stderr=subprocess.STDOUT,timeout=20)
        require(log.stat().st_size<=2*MIB,'PAUSE_LOG_CAP')
        return dict(exit=result.returncode,argv=argv,log=str(log))

    def _attempt(self,n):
        return OWNER/'attempts'/TARGET/f'compute-{n:03}'

    def worker_live(self,row):
        base=self._attempt(1)
        start=self.out/'producer_attempts/001/started.json'
        if not start.is_file():
            return False
        p,_=doc(start)
        a,_=doc(base/'adapter_launched.json')
        return (p['task_identity']==self.new_ids[TARGET] and p['index']==1 and p['mode']=='fresh'
                and p['pid']==a['adapter_pid'] and p['group']==a['pgid']==row['pgid']==row['pid']
                and a['claim_token']==row['claim_token']
                and a['argv_sha256']==self.core.digest(self.nodes[TARGET]['task']['command'])
                and self.process(p['pid'])==(p['group'],a['adapter_start_identity'])
                and self.process(row['pid'])==(row['pgid'],row['start_identity']))

    def bucket_pins(self,*,hash_payload):
        if not self.out.exists():
            return {}
        scope,scope_pin=doc(self.out/'scope.json')
        require(scope['task_id']==TARGET and scope['task_identity']==self.new_ids[TARGET]
                and scope['periods']==list(PERIODS),'EXACT_OUTPUT_CHECKPOINT_SCOPE')
        found={}
        payload_bytes=0
        for m in PERIODS:
            parent=self.out/f'period={m}'
            if not parent.exists():
                continue
            for folder in sorted(parent.iterdir()):
                match=re.fullmatch(r'bucket=(\d\d)',folder.name)
                if not match:
                    require(re.fullmatch(r'bucket=\d\d\.pending',folder.name) is not None,'UNKNOWN_BUCKET_DIRECTORY')
                    continue
                n=int(match[1])
                require(0<=n<64 and folder.is_dir() and safe(folder)==folder,'BAD_COMMITTED_BUCKET_PATH')
                commit,pin=doc(folder/'commit.json')
                require(commit['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED' and commit['origin']=='REAL'
                        and commit['period']==m and commit['bucket']==n
                        and commit['key_sha256']==scope['bucket_keys'][m][str(n)] and set(commit['files'])==FILES,
                        'CHECKPOINT_COMMIT_SCHEMA_OR_KEY')
                tables={}
                for field,ref in commit['files'].items():
                    p=safe(folder/(field+'.parquet'))
                    stat=p.stat()
                    require(ref['path']==str(p) and p.is_file() and stat.st_size==ref['bytes'],'CHECKPOINT_TABLE_SCOPE')
                    payload_bytes+=stat.st_size
                    require(payload_bytes<=self.scope['storage_cap'],'CHECKPOINT_BODY_BUDGET')
                    if hash_payload:
                        checksum=sha256()
                        with p.open('rb') as stream:
                            for buf in iter(lambda:stream.read(MIB),b''):
                                checksum.update(buf)
                            end=os.fstat(stream.fileno())
                        require(checksum.hexdigest()==ref['sha256'] and file_id(stat)==file_id(end)==file_id(p.stat()),
                                'CHECKPOINT_TABLE_CHANGED')
                    tables[field]=ref
                found[f'{m}:{n:02}']=dict(commit=pin,files=tables,keys=commit['keys'],samples=commit['samples'])
        return found

    def pending(self):
        return [str(p) for m in PERIODS for p in sorted((self.out/f'period={m}').glob('bucket=*.pending'))]

    def target_native(self, phase, attempt, mode, *, success):
        d=OWNER/'attempts'/TARGET/f'{phase}-{attempt:03}'
        x,xpin=doc(d/'exit.json')
        need_cmd=self.nodes[TARGET]['task']['command' if phase=='compute' else 'check_command']
        argv=self.core.digest(need_cmd)
        require(x['phase']==phase and x['mode']==mode and x['adapter_pid']==x['pid']
                and type(x['native_exit']) is int and ((x['native_exit']==0)==success)
                and x['reason']==(None if success else 'OPERATOR_STOP'),'TARGET_NATIVE_EXIT_OR_MODE')
        pins={}
        for k in ('worker_launched','adapter_launched','worker_completed'):
            value,pin=doc(d/(k+'.json'),x['proofs'][k])
            require(value['claim_token']==x['claim_token'] and value['argv_sha256']==argv
                    and value['pid']==value['pgid']==x['supervisor_pid']==x['supervisor_pgid']
                    and value['start_identity']==x['supervisor_start_identity'],'TARGET_NATIVE_COMMAND_PROOF')
            if k=='adapter_launched':
                require(value['adapter_pid']==x['pid']
                        and value['adapter_start_identity']==x['adapter_start_identity'],'TARGET_ADAPTER_START_IDENTITY')
            if k=='worker_completed':
                require(value['adapter_pid']==x['pid'] and value['native_exit']==x['native_exit'],'TARGET_ADAPTER_REAL_EXIT')
            pins[k]=pin
        return dict(exit=xpin,pid=x['pid'],native_exit=x['native_exit'],mode=mode,proofs=pins)

    def paused_proof(self,task):
        record=self.target_native('compute',1,'fresh',success=False)
        start,pin=doc(self.out/'producer_attempts/001/started.json')
        require(start['pid']==record['pid'] and start['task_identity']==task['identity'] and start['index']==1,
                'PAUSED_PRODUCER_ATTEMPT_ID')
        require(not (self.out/'producer_attempts/001/complete.json').exists(),'FIRST_ATTEMPT_ACTUALLY_COMPLETED')
        return record|{'producer_started':pin}

    def final_result(self,rows,frozen):
        row=rows[TARGET]
        require(row['compute_attempts']==2 and row['check_attempts']==1 and row['compute_failures']==0,
                'EXACT_FRESH_AND_ONE_RESUME_ATTEMPTS')
        compute=self.target_native('compute',2,'checkpoint',success=True)
        checked=self.target_native('check',1,'checkpoint',success=True)
        old_start,old_pin=doc(self.out/'producer_attempts/001/started.json')
        new_start,new_pin=doc(self.out/'producer_attempts/002/started.json')
        final,final_pin=doc(self.out/'producer_attempts/002/complete.json')
        require(new_start['index']==2 and new_start['pid']==compute['pid'] and new_start['mode']=='checkpoint'
                and final['producer']==new_pin and final['scope']==new_start['scope']==old_start['scope']
                and final['effects'] is False,'RESUMED_PRODUCER_CLOSURE')
        buckets=self.bucket_pins(hash_payload=True)
        require(len(buckets)==128 and set(frozen)<set(buckets)
                and all(buckets.get(k)==b for k,b in frozen.items())
                and final['previous_committed']==len(frozen) and final['new_committed']==128-len(frozen),
                'PRESERVED_PREFIX_AND_ONLY_MISSING_BUCKETS')
        refs={}
        for key,b in buckets.items():
            m,n=key.split(':')
            j=str(int(n))
            producer=old_pin if key in frozen else new_pin
            require(final['commits'][m][j]==b['commit'] and final['bucket_producers'][m][j]==producer,
                    'FINAL_BUCKET_ATTEMPT_OWNERSHIP')
            refs.update({v['path']:v for v in b['files'].values()})
        intents=set((self.out/'producer_attempts/002/intents').glob('*.json'))
        wanted={self.out/'producer_attempts/002/intents'/(k.replace(':','-')+'.json') for k in set(buckets)-set(frozen)}
        require(intents==wanted and sum(x['keys'] for x in buckets.values())==739368
                and sum(x['samples'] for x in buckets.values())==5832,'RESUME_INTENTS_OR_FINAL_BUCKET_COUNTS')
        for path in intents:
            intent,_=doc(path)
            key=f"{intent['period']}:{intent['bucket']:02}"
            c,_=doc(buckets[key]['commit']['path'],buckets[key]['commit'])
            require(intent==dict(period=c['period'],bucket=c['bucket'],attempt=new_pin,key_sha256=c['key_sha256']),
                    'RESUME_INTENT_CONTENT')
        summary,receipt=doc(OWNER/'attempts'/TARGET/'check-001/receipt.json')
        cnt=summary['observed']['counts']
        require(str(row['receipt'])==receipt['path']
                and cnt['structure']==dict(mode='full',checked=739368,expected=739368,differences=0)
                and cnt['numeric']==dict(mode='prespecified_sample',checked=5832,expected=5832,differences=0)
                and summary['artifacts']==[final_pin],'EXACT_FINAL_INDEPENDENT_RECEIPT')
        # Native result identity includes retained partial files. The committed
        # files above are also checked against their own per-table SHA pins.
        require(self.core.checked_receipt(Path(receipt['path']),self.nodes[TARGET])==row['result_identity'],
                'FINAL_PASS_FINGERPRINT')
        return dict(all_tasks_passed=13,commits=128,original_commits=len(frozen),new_commits=128-len(frozen),
                    structure_keys=739368,prespecified_numeric_cases=5832,all_keys_independent_arithmetic=False,
                    compute=compute,independent_check=checked,check_receipt=receipt,completed=final_pin,
                    verified_physical_parquet=len(refs),supervisor_raw_prepare_reads=0,effects=False)
