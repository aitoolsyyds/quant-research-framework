"""D47: explicit byte supply -> frozen eight-family calculate -> exact typed parts.
Default mode is metadata/stat preflight. No scheduler, registry, or formula implementation.
"""
import sys
sys.dont_write_bytecode = True
from pathlib import Path
import argparse, gc, gzip, hashlib, importlib.util, json, math, os, resource, time, signal
from collections import Counter
from datetime import date, datetime
from decimal import Decimal, getcontext, ROUND_HALF_EVEN
from fractions import Fraction

H = Path(__file__).resolve().parent
N = H.parent.parent  # v5 script lives in exclusive child directory
PROJECT = N.parents[2]
ORDER = ('PRICE265','MONTH56','REFERENCE5','AGEFAM2','DYNAMIC34','FISCAL162','HISTORY2','BETA1')
MiB = 1024**2

def sha(raw): return hashlib.sha256(raw).hexdigest()
def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module

def typed(x):
    """Lossless native scalar tags; regular dictionaries cannot impersonate a tag."""
    if x is None or type(x) in (str, bool, int): return x
    if type(x) is float:
        return {'$d47':'float64_hex','value':x.hex()}
    if type(x) is Fraction: return {'$d47':'Fraction','numerator':x.numerator,'denominator':x.denominator}
    if type(x) is Decimal: return {'$d47':'Decimal','value':str(x)}
    if isinstance(x, (date,datetime)): return {'$d47':type(x).__name__,'value':x.isoformat()}
    if type(x) in (tuple,list): return [typed(v) for v in x]
    if type(x) is dict:
        if any(type(k) is not str for k in x): raise TypeError('STRING_METADATA_KEYS_ONLY')
        if '$d47' in x: return {'$d47':'dict','items':[[k,typed(v)] for k,v in x.items()]}
        return {k:typed(v) for k,v in x.items()}
    raise TypeError('UNSUPPORTED_OUTPUT_TYPE:'+type(x).__name__)

def dumps(x): return (json.dumps(typed(x),ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode()

class Supply:
    """A file is opened once, read/hash/verified from the same buffer, then shared."""
    def __init__(self, store, cap=32*MiB, on_read=None):
        self.store=store; self.cap=cap; self.bytes=0; self.ledger={}; self.on_read=on_read
    def give(self,pin):
        p=pin['path']
        if p in self.ledger: return
        if 89691902+self.bytes+pin['bytes']>128*MiB: raise ValueError('CUMULATIVE_SOURCE_CAP_BEFORE_OPEN')
        if self.bytes+pin['bytes']>self.cap: raise ValueError('SOURCE_READ_CAP_BEFORE_OPEN')
        before=Path(p).stat()
        with Path(p).open('rb') as f: raw=f.read(pin['bytes']+1)
        self.bytes+=len(raw)
        after=Path(p).stat()
        self.ledger[p]={'bytes':len(raw),'sha256':sha(raw),'opens':1,'before_mtime_ns':before.st_mtime_ns,'after_mtime_ns':after.st_mtime_ns}
        if before.st_size!=pin['bytes'] or (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns): raise ValueError('INPUT_DRIFT')
        self.store.supply(p,raw)  # frozen B42_2 checks accepted SHA and size
        if self.on_read:self.on_read(len(self.ledger),p,self.ledger[p])

class ProjectReads:
    """Conservative logical full-file charge per project open, including imports.
    Does not claim OS physical/device bytes. Runtime/site-packages outside project excluded.
    """
    def __init__(self,pins,output,execute):
        self.source=set(pins); self.output=Path(output).resolve(); self.execute=execute
        self.control_bytes=0;self.source_opens={};self.paths={};self.in_hook=False
    def hook(self,event,args):
        if event!='open' or self.in_hook: return
        p,mode,flags=args
        if not isinstance(p,(str,bytes,os.PathLike)): return
        if (isinstance(mode,str) and any(c in mode for c in 'wax+')) or (type(flags)is int and flags&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC)): return
        self.in_hook=True
        try:
            q=Path(p).resolve()
            if not q.is_relative_to(PROJECT) or q.is_relative_to(self.output): return
            s=str(q)
            if s in self.source:
                if not self.execute: raise ValueError('PREPARATION_NUMERIC_BODY_FORBIDDEN')
                n=self.source_opens.get(s,0)+1
                if n>1: raise ValueError('ONE_SOURCE_OPEN_ONLY')
                self.source_opens[s]=n
                return
            # No missing-supply fallback, unlisted numeric file, or old answer access.
            if q.suffix.lower() in ('.parquet','.npz','.npy','.csv','.gz','.zip','.duckdb','.pkl'):
                raise ValueError('UNLISTED_NUMERIC_INPUT_FORBIDDEN:'+s)
            size=q.stat().st_size if q.exists() else 0
            if self.control_bytes+size>128*MiB: raise ValueError('PUBLIC_CONTROL_LOGICAL_READ_CAP')
            self.control_bytes+=size
            r=self.paths.setdefault(s,{'opens':0,'logical_fullfile_bytes':0});r['opens']+=1;r['logical_fullfile_bytes']+=size
        finally: self.in_hook=False

class Run:
    def __init__(self,out,output_class,output_cap):
        p=Path(out)
        if p.exists(): raise ValueError('EXISTING_RUN_PRESERVED_NO_AUTO_RESUME')
        self.output=output_class(p,output_cap); self.refs=[];self.phase='created';self.committed=[]
        self.started=time.monotonic();self.peak_rss=0
    def observe(self):
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        if sys.platform!='darwin':rss*=1024
        self.peak_rss=max(self.peak_rss,rss)
        if rss>2*1024**3:raise MemoryError('OBSERVED_RSS_CAP_2GIB')
        return rss
    def write(self,name,raw):
        self.output.write_bytes(name,raw)
        ref={'path':name,'bytes':len(raw),'sha256':sha(raw)};self.refs.append(ref);return ref
    def checkpoint(self,batch,phase,extra=None):
        self.phase=batch+':'+phase;self.observe()
        self.write('checkpoints/'+self.phase.replace(':','_')+'.json',dumps({'phase':self.phase,'pid':os.getpid(),'elapsed_s':time.monotonic()-self.started,**(extra or {})}))
        self.output.append_log('run.log',self.phase+'\n')
        print(self.phase,flush=True)
    def commit(self,batch,rows,receipt):
        parts=[]
        for i in range(0,len(rows),256):
            body=b''.join(dumps(r) for r in rows[i:i+256])
            parts.append(self.write(f'parts/{batch}_{i//256:05}.jsonl.gz',gzip.compress(body,mtime=0)))
        rp=self.write('receipts/'+batch+'.json',dumps(receipt))
        self.write('commits/'+batch+'.json',dumps({'batch':batch,'rows':len(rows),'parts':parts,'receipt':rp,'states':dict(Counter(r['state']for r in rows))}))
        self.committed.append(batch)


def run_families(plan,api,factory,run,supply):
    for batch in plan['families']:
        family=plan['families'][batch]
        run.checkpoint(batch,'before_supply',{'source_ids':len(family['source_ids'])})
        for pin in family['inputs']: supply.give(pin)
        run.write('ledgers/'+batch+'_supplied.json',dumps({'source_bytes_cumulative':supply.bytes,'reads':supply.ledger}))
        run.checkpoint(batch,'supplied',{'source_bytes_cumulative':supply.bytes})
        rows=None
        try:
            meta=factory.describe(batch)
            scope=api.scope({batch:meta},origin='REAL')
            requests=[api.request(sid,scope) for sid in family['source_ids']]
            rows,receipt=api.calculate_real(requests,factory,scope)
            expected={(q['source_id'],s,c)for q in requests for s in q['security_ids']for c in q['components']}
            got=[(r['source_id'],r['security_id'],r['component_id'])for r in rows]
            if len(set(got))!=len(got) or set(got)!=expected:raise ValueError('EXACT_COMPONENT_KEYSET')
            run.observe();run.commit(batch,rows,receipt)
            run.checkpoint(batch,'committed',{'rows':len(rows)})
        finally:
            factory.release(batch); rows=None;gc.collect()
        run.observe()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true',help='REAL execution; currently awaiting controller release, not used during D47 preparation')
    parser.add_argument('--run-id',default='metadata_preflight')
    args=parser.parse_args()
    if not args.run_id.replace('_','').replace('-','').isalnum():raise ValueError('SIMPLE_RUN_ID')
    out=H/'runs'/args.run_id
    contract=json.loads((H/'run_plan_history_beta_v6.json').read_text())
    pins={r['path']:r for r in contract['inputs']}
    meter=ProjectReads(pins,out,args.execute)
    meter.control_bytes=contract['bootstrap_bytes']
    sys.addaudithook(meter.hook)
    # Only signed public/control objects are loaded here. Numeric objects are stat-only.
    def control(pin):
        raw=Path(pin['path']).read_bytes()
        if len(raw)!=pin['bytes']or sha(raw)!=pin['sha256']:raise ValueError('PUBLIC_CONTROL_PIN:'+pin['path'])
        return raw
    for pin in contract['code_pins']:control(pin)
    plan=json.loads(control(contract['factory_plan_pin']))
    factory_module=load_module('d47_factory',contract['factory_code'])
    metadata_factory=factory_module.ContextFactory(plan,None)
    preflight=metadata_factory.preflight()
    for pin in contract['inputs']:
        s=Path(pin['path']).stat()
        if s.st_size!=pin['bytes'] or s.st_mtime_ns!=pin['mtime_ns']:raise ValueError('EXACT_INPUT_STAT:'+pin['path'])
    output_module=load_module('d47_output',contract['output_code'])
    run=Run(out,output_module.OutputRoot,128*MiB if args.execute else 32*MiB)
    run.write('process.json',dumps({'pid':os.getpid(),'mode':'REAL'if args.execute else 'METADATA_ONLY','started_at':datetime.now().astimezone().isoformat(),'command':sys.argv}))
    run.write('preflight.json',dumps(preflight))
    try:
        if args.execute:
            # This switch is a task-scope boundary, not a replacement for native authorization.
            if not contract['real_execution_released']:raise ValueError('WAIT_CONTROLLER_V5_RELEASE')
            for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[key]='2'
            import pyarrow as pa
            def interrupted(signum,frame):raise InterruptedError('SIGNAL_RECEIVED:'+str(signum))
            signal.signal(signal.SIGTERM,interrupted);signal.signal(signal.SIGINT,interrupted)
            signal.signal(signal.SIGALRM,lambda *_:run.observe())
            signal.setitimer(signal.ITIMER_REAL,0.25,0.25)
            pa.set_cpu_count(2);pa.set_io_thread_count(2)
            getcontext().prec=80;getcontext().rounding=ROUND_HALF_EVEN
            sys.path.insert(0,str(Path(contract['api_code']).parent))
            api=load_module('d47_api',contract['api_code'])
            binding_helper=load_module('d47_v6_binding',contract['history_binding_helper']['path'])
            active_binding=binding_helper.bind(api,contract['active_clock_candidate'])
            run.write('active_runtime_binding.json',dumps(active_binding))
            factory=factory_module.ContextFactory(plan,api)
            supply=Supply(factory.store,on_read=lambda n,pinpath,item:run.write(f'ledgers/source_{n:04}.json',dumps({'path':pinpath,**item,'validated_by_frozen_factory':True,'process_source_bytes':supply.bytes})))
            run_families({**plan,'families':{b:plan['families'][b] for b in contract['recovery_families']}},api,factory,run,supply)
            run.write('source_read_ledger.json',dumps(supply.ledger))
            run.write('completed.json',dumps({'families':run.committed,'source_bytes':supply.bytes,'input_objects':len(supply.ledger),'formula_scope':3,'preserved_prior_sources':524,'preserved_prior_families':6,'cumulative_source_lower_bound':69403730+supply.bytes,'cumulative_source_conservative_upper_bound':89691902+supply.bytes,'skip6':plan['skip6'],'exit':0,'threads':[pa.cpu_count(),pa.io_thread_count()]}))
        else:
            run.write('metadata_only.json',dumps({'status':'WAIT_CONTROLLER_V5_RELEASE','numeric_body_reads':0,'factor_calls':0,'unique_inputs':len(pins),'bytes_planned':sum(r['bytes']for r in pins.values()),'families':contract['recovery_families']}))
    except BaseException as e:
        run.write('failure.json',dumps({'error_type':type(e).__name__,'error':str(e),'phase':run.phase,'committed':run.committed,'exit':1,'resume':'NO_AUTO_REPLAY; preserve parts, request exact remaining-read recovery scope'}))
        if 'supply'in locals():run.write('source_read_ledger_failure.json',dumps(supply.ledger))
        raise
    finally:
        signal.setitimer(signal.ITIMER_REAL,0)
        observation_error=None
        try:run.observe()
        except BaseException as e:observation_error=repr(e)
        if 'supply'in locals():run.write('source_read_ledger_final.json',dumps({'reads':supply.ledger,'process_bytes':supply.bytes,'prior_source_lower_bound':69403730,'prior_source_upper_bound':89691902,'cumulative_lower_bound':69403730+supply.bytes,'cumulative_conservative_upper_bound':89691902+supply.bytes}))
        run.write('final_status.json',dumps({'native_exit':None,'program_exception_unwinding':None if sys.exc_info()[0]is None else sys.exc_info()[0].__name__,'observation_error':observation_error,'committed':run.committed,'phase':run.phase,'note':'Native exit must be collected externally; SIGKILL/power loss may prevent final writes.'}))
        run.write('control_read_ledger.json',dumps({'definition':'conservative logical full-file bytes per project open, not physical device IO','bytes':meter.control_bytes,'paths':meter.paths,'confirmed_prior_control_lower_bound':71653723,'prior_v3_control_final_unknown':True,'cumulative_control_lower_bound':71653723+meter.control_bytes,'source_opens':meter.source_opens,'bootstrap_before_audit_bytes':contract['bootstrap_bytes'],'rss_peak_bytes':run.peak_rss,'elapsed_s':time.monotonic()-run.started}))
        if observation_error and sys.exc_info()[0]is None:raise MemoryError(observation_error)
    print(json.dumps({'status':'METADATA_READY'if not args.execute else 'COMPLETE_WAIT_INDEPENDENT_QA','output':str(out),'pid':os.getpid()}),flush=True)

if __name__=='__main__':main()
