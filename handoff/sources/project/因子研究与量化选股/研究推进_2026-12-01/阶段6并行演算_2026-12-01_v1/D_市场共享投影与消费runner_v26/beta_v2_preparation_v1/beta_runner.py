"""Future full-namespace entry. Method-only receipt never opens a data body."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
import argparse,json,hashlib,os,signal,time,gzip,csv
from datetime import datetime
from dataclasses import asdict
from gate import sha,load_module,GateError
from io_ledger import Ledger,TransferLimit
from spool import atomic_json
import native_policy as N
HERE=Path(__file__).resolve().parent;P=HERE.parent
class SplitLedger(Ledger):
    def __init__(self,source_cap,derived_cap,root,sources,allowed,runroot):
        super().__init__(source_cap+derived_cap,root,allowed,runroot);self.sources=set(sources);self.caps={'source':source_cap,'derived':derived_cap};self.domains={'source':0,'derived':0}
    def open(self,original,file,*args,**kwargs):
        if not isinstance(file,int):
            path=str(Path(file).resolve());mode=args[0]if args else kwargs.get('mode','r')
            if path in self.sources and any(c in mode for c in 'wax+'):
                raise TransferLimit('IMMUTABLE_SOURCE_OPEN_WRITE_DENIED')
        return super().open(original,file,*args,**kwargs)
    def charge(self,path,n,action):
        domain='source'if path in self.sources else'derived'
        if domain=='source'and action!='read':raise TransferLimit('IMMUTABLE_SOURCE_WRITE_DENIED')
        if self.domains[domain]+n>self.caps[domain]:raise TransferLimit('BETA_'+domain.upper()+'_IO_CAP_BEFORE_TRANSFER')
        super().charge(path,n,action);self.domains[domain]+=n
    def report(self):
        x=super().report();x['separate_caps']=self.caps;x['domain_transfer_bytes']={k:sum(n for(p,a),n in self.counts.items()if('source'if p in self.sources else'derived')==k)for k in self.caps};return x

def guard(receipt_path,expected_sha,ready_sha):
    p=Path(receipt_path).resolve();controller=P.parents[2]/'中控/新中控接手_2026-12-01'
    if p.parent!=controller.resolve()or sha(p)!=expected_sha:raise GateError('BETA_EXACT_CONTROLLER_RECEIPT_REQUIRED')
    r=json.loads(p.read_text());contract=json.loads((HERE/'run_plan.json').read_text())
    if r.get('status')!='CONTROLLER_AUTHORIZE_D26_BETA_V2_FULL_NAMESPACE_BOUNDED_RUN':raise GateError('METHOD_ONLY_IS_NOT_DAILY_READ_PERMISSION')
    if r.get('project_version')!=N.VERSION or r.get('source_id')!='OSAP:2026.10:BetaTailRisk' or r.get('purpose')!='stage6_numeric_validation':raise GateError('BETA_VERSION_SOURCE_PURPOSE_REJECT')
    for key in ['budgets','source_projection','clock','math']:
        if r.get(key)!=contract[key]:raise GateError('BETA_EXACT_SCOPE:'+key)
    if sha(HERE/'CODE_READY.json')!=ready_sha:raise GateError('BETA_CODE_READY_DRIFT')
    m=json.loads((HERE/'CODE_READY.json').read_text())['manifest']
    if sha(m['path'])!=m['sha256']:raise GateError('BETA_CODE_MANIFEST_DRIFT')
    for pin in json.loads(Path(m['path']).read_text())['files']+contract['support_pins']:
        if Path(pin['path']).stat().st_size!=pin['bytes']or sha(pin['path'])!=pin['sha256']:raise GateError('BETA_SUPPORT_DRIFT:'+pin['path'])
    monthly=r.get('monthly_input')
    if not monthly or monthly.get('independently_accepted')is not True:raise GateError('ACCEPTED_MONTHLY_SUBSET_BINDING_REQUIRED')
    # Only metadata receipt/manifest before actual Stage5 gate, not monthly data.
    for name in ['input_acceptance','manifest']:
        pin=monthly[name]
        if sha(pin['path'])!=pin['sha256']:raise GateError('MONTHLY_METADATA_DRIFT')
    v16=json.loads(Path(contract['v16_contract']).read_text());sys.path.insert(0,str(Path(v16['stage5_reader']).parent));module=load_module('d26_beta_actual_stage5',v16['stage5_reader']);reader=module.Stage5Reader();identity=reader.guard_identity();decisions=[]
    for sid,role,fields in v16['original_qualifications']:
        if sid!='OSAP:2026.10:BetaTailRisk':continue
        d=reader.read_for_use(sid,role,purpose=r['purpose'],**identity,binding={'fields':fields},stage5_approval=v16['stage5_approval'])
        if not d.allowed:raise GateError('BETA_ORIGINAL_STAGE5_REJECT')
        decisions.append(asdict(d))
    if len(decisions)!=1:raise GateError('BETA_ORIGINAL_QUALIFICATION_COUNT')
    return contract,r,decisions

def run(args):
    # Receipt metadata only, body hash and decode are later than guard.
    c=json.loads((HERE/'run_plan.json').read_text());root=HERE/'runs'/args.run_id
    if not args.run_id or any(x not in 'abcdefghijklmnopqrstuvwxyz0123456789_-'for x in args.run_id):raise ValueError('BAD_RUN_ID')
    existed=root.exists()
    if existed and not args.resume:raise ValueError('EXISTING_RUN_REQUIRES_EXPLICIT_RESUME')
    r=json.loads(Path(args.receipt).read_text());monthly=r.get('monthly_input',{});sourcepaths=[x['path']for x in c['source_projection']['files']]
    allowed=sourcepaths+[x['path']for x in monthly.get('payloads',[])]
    root.mkdir(parents=True,exist_ok=True);ledger=SplitLedger(c['budgets']['source_projection_bytes_cap'],c['budgets']['derived_spool_checkpoint_IO_cap'],P.parents[3],sourcepaths,allowed,root);start=time.monotonic();exitcode=1
    identity={'receipt_sha256':args.receipt_sha256,'CODE_READY_sha256':args.code_ready_sha256,'version':N.VERSION}
    if existed:
        if json.loads((root/'run_identity.json').read_text())!=identity:raise ValueError('RESUME_IDENTITY_DRIFT')
        old=json.loads((root/'io_ledger.json').read_text())
        for e in old['entries']:
            key=e['path'],e['action'];ledger.counts[key]=e['bytes'];ledger.calls[key]=e['calls'];ledger.total+=e['bytes']
        ledger.domains={k:sum(n for(p,a),n in ledger.counts.items()if('source'if p in ledger.sources else'derived')==k)for k in ledger.caps}
        if any(ledger.domains[k]>ledger.caps[k]for k in ledger.caps):raise ValueError('PRIOR_IO_ALREADY_OVER_CAP')
    def stop(*_):raise TimeoutError('BETA_1800S_CHECKPOINT_RETAINED_NO_AUTO_REPLAY')
    signal.signal(signal.SIGALRM,stop);signal.alarm(1800)
    try:
        with ledger:
            c,r,decisions=guard(args.receipt,args.receipt_sha256,args.code_ready_sha256)
            atomic_json(root/'run_identity.json',identity)
            atomic_json(root/'preflight.json',{'actual_Stage5':decisions,'before_body':True,'receipt_sha256':args.receipt_sha256,'project_version':N.VERSION})
            ledger.authorized=True
            import pyarrow as pa,pyarrow.parquet as pq
            import projection
            pa.set_cpu_count(2);pa.set_io_thread_count(2)
            # Verify only already-produced narrow monthly payload, never reopen original64monthly.
            monthly=r['monthly_input'];pins=monthly['payloads']
            for pin in pins:
                if Path(pin['path']).stat().st_size!=pin['bytes']or sha(pin['path'])!=pin['sha256']:raise ValueError('MONTHLY_NARROW_PAYLOAD_DRIFT')
            targets=json.loads(Path(monthly['age_output']).read_text());targets=[x['permaticker']for x in targets]
            if len(targets)!=2590 or len(set(targets))!=2590:raise ValueError('FULL_TARGET_POOL_REQUIRED')
            plan=json.loads((P/'strict_footer_plan.json').read_text());parts=[x for x in plan['parts']if x['kind']=='daily']
            if {x['path']for x in parts}!=set(sourcepaths):raise ValueError('DAILY_WHITELIST_MISMATCH')
            broad=json.loads((P/'run_contract.json').read_text());broad['budgets'].update(global_actual_input_bytes_cap=c['budgets']['source_projection_bytes_cap'],external_spill_cap_bytes=c['budgets']['spill_cap'])
            # Native ParquetWriter paths must use tracked Python output objects.
            original=pq.ParquetWriter
            class TrackedWriter:
                def __init__(self,path,*a,**kw):self.file=Path(path).open('wb');self.writer=original(self.file,*a,**kw)
                def __enter__(self):return self
                def write_table(self,*a,**kw):return self.writer.write_table(*a,**kw)
                def __exit__(self,*a):self.writer.close();self.file.close()
            pq.ParquetWriter=TrackedWriter
            try:out=projection.project_all(dict(plan,parts=parts),root,targets,broad)
            finally:pq.ParquetWriter=original
            index={}
            for part in out['parts']:
                for sub in part['partitions']:index.setdefault(sub['month'],[]).append([part['key'],sub])
            if '__UNKNOWN_MONTH__'in index:raise ValueError('UNKNOWN_DATE_CANNOT_ASSIGN_MONTH_REFERENCE_KEEP_ALL_SPOOL')
            cal=c['calendar']
            if sha(cal['path'])!=cal['sha256']:raise ValueError('CALENDAR_DRIFT')
            with gzip.open(cal['path'],'rt')as f:calendar=list(csv.DictReader(f))
            clocks=N.month_clocks(calendar,index,datetime.fromisoformat(c['clock']));tail={};(root/'tail').mkdir(exist_ok=True)
            from sparse_spool import SpoolReader
            spoolreader=SpoolReader([root/'spool'/p['key']/'data.parquet'for p in out['parts']])
            for month,parts in sorted(index.items()):
                saved=root/'tail'/(month+'.json');receipt=root/'tail'/(month+'.receipt.json')
                if saved.exists()and receipt.exists():
                    pin=json.loads(receipt.read_text())
                    if sha(saved)!=pin['sha256']:raise ValueError('TAIL_CHECKPOINT_HASH_DRIFT')
                    z=json.loads(saved.read_text())
                    if z['locator_partitions']!=parts or z['definition_version']!=N.VERSION:raise ValueError('TAIL_CHECKPOINT_INPUT_DRIFT')
                    tail[month]=z;continue
                def stream():
                    for key,s in parts:
                        for batch in spoolreader.batches(root/'spool'/key/'data.parquet',s['row_group']):yield from batch.to_pylist()
                z=N.tail_stream(stream(),clocks[month],accepted_v16_rules=True);z.update(month=month,locator_partitions=parts);atomic_json(saved,z);atomic_json(receipt,{'sha256':sha(saved),'version':N.VERSION});tail[month]=z
                if projection.rss_bytes()>c['budgets']['RSS_cap']:raise ValueError('BETA_RSS_CAP')
                print('TAIL_COMPLETE',month,z['status'],flush=True)
            if sum(z['population_rows']for z in tail.values())!=35797987:raise ValueError('FULL_CENSUS_ROW_LOSS')
            results=[];seen=set()
            for pin in monthly['history_parts']:
                with Path(pin['path']).open('rb')as f:t=pq.read_table(f)
                if t.nbytes>67108864:raise ValueError('MONTHLY_HISTORY_ARROW_CAP')
                by={}
                for row in t.to_pylist():
                    if row['permaticker']in targets:by.setdefault(row['permaticker'],[]).append(row)
                for native,history in by.items():
                    if native in seen:raise ValueError('MONTHLY_CLASS_SPLIT_ACROSS_PARTS')
                    seen.add(native);history.sort(key=lambda x:x['month'])
                    z=N.beta_window(history,tail,clocks,accepted_v16_rules=True)if history[-1]['month']=='2020-12'else{'value':None,'status':'NO_OBSERVED_TARGET_MONTH'}
                    z.update(permaticker=native,source_id='OSAP:2026.10:BetaTailRisk',definition_version=N.VERSION,month='2020-12');results.append(z)
                    if projection.rss_bytes()>c['budgets']['RSS_cap']:raise ValueError('BETA_RSS_CAP')
            results.extend({'permaticker':n,'value':None,'status':'NO_OBSERVED_TARGET_HISTORY','source_id':'OSAP:2026.10:BetaTailRisk','definition_version':N.VERSION,'month':'2020-12'}for n in targets if n not in seen)
            if len(results)!=2590:raise ValueError('BETA_KEY_COUNT')
            atomic_json(root/'beta.json',results)
            if sum(p.stat().st_size for p in root.glob('*.json'))>c['budgets']['output_cap']:raise ValueError('BETA_OUTPUT_CAP')
            atomic_json(root/'result.json',{'status':'COMPLETE_NATIVE_BETA_WAIT_INDEPENDENT_ACCEPTANCE','rows':len(results),'source_rows':35797987,'native_classes':16969,'elapsed':time.monotonic()-start,'max_RSS_bytes':projection.rss_bytes(),'version':N.VERSION,'monthly_original_RG_reads':0,'effects':False});exitcode=0
    except BaseException as e:atomic_json(root/'FAILED_RETAINED.json',{'error':repr(e),'automatic_replay':False});raise
    finally:
        signal.alarm(0);atomic_json(root/'io_ledger.json',ledger.report());atomic_json(root/'exit.json',{'PID':os.getpid(),'exit_code':exitcode,'elapsed':time.monotonic()-start})
if __name__=='__main__':
    ap=argparse.ArgumentParser();ap.add_argument('--receipt',required=True);ap.add_argument('--receipt-sha256',required=True);ap.add_argument('--code-ready-sha256',required=True);ap.add_argument('--run-id',required=True);ap.add_argument('--resume',action='store_true');run(ap.parse_args())
