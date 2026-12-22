"""Execute the real monthly read-only admission against the exact authorized year pins."""
from datetime import datetime
import json
import os
from pathlib import Path
import sys
import time
from types import FunctionType
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
MONTH = 'month61.33.2015'
OWNER = HERE/MONTH
sys.path.insert(0,str(HERE))
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import REAL_LOCK,checked,load,need,observed_openers,pin,read,runtime,seal

SUFFIXES = {'.parquet','.zip','.gz','.arrow','.feather','.sqlite','.sqlite3','.db','.zst','.npz','.csv'}


def main():
    c = read(HERE/'MONTH_CONTROL.json')
    m = c['month']
    year = read(checked(m['year_readset']))
    groups = {'prepared_cache':year['prepared_payloads'],'B_frozen_packet':year['B_payloads'],'public_reference':year['public_references']}
    permitted = {r['path']:(label,r) for label,refs in groups.items() for r in refs}
    need(len(permitted)==21 and [len(x) for x in groups.values()]==[12,6,3]
         and year['scope']==m['scope']==MONTH and not year['original_quote_ok'],'EXACT_YEAR_PAYLOAD_PACKETS_REQUIRED')
    audit_opens = []
    def guard(event,args):
        if event!='open' or isinstance(args[0],int):
            return
        p = Path(os.fsdecode(args[0])).resolve()
        need(p!=REAL_LOCK,'READ_ONLY_ADMISSION_MUST_NOT_OPEN_PRODUCTION_LOCK')
        if args[2] & (os.O_RDWR|os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
            need(p.is_relative_to(HERE) or p==Path('/dev/null'),'WRITE_OUTSIDE_OWN_WAVE')
        if p.suffix.lower() in SUFFIXES:
            need(str(p) in permitted,'INPUT_OUTSIDE_EXACT_YEAR_PERMISSION '+str(p))
            audit_opens.append(str(p))
    sys.addaudithook(guard)
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'USE_PYTHON_I_B')
    _,_,memory_available = runtime(c['installed'])
    src = read(MONTHLY/'wave23/RELEASE.json')['files']['coordinator']
    real = load('_existing_monthly_native_admission',checked(src))
    proof = {}
    def traced(ref):
        out = checked(ref)
        if str(out) in permitted:
            label,expected = permitted[str(out)]
            need(ref==expected,'INPUT_BODY_NOT_FROM_EXPLICIT_READSET')
            proof[str(out)] = {'role':label,'actual_sha256':ref['sha256'],'bytes':ref['bytes'],'path':str(out)}
        return out
    namespace = real.month_preflight.__globals__ | {'CONTRACT':HERE/'MONTH_CONTROL.json','MONTH':MONTH,'checked':traced}
    admitted = FunctionType(real.month_preflight.__code__,namespace,real.month_preflight.__name__,
                            real.month_preflight.__defaults__,real.month_preflight.__closure__)
    admitted.__kwdefaults__ = real.month_preflight.__kwdefaults__
    begin = time.monotonic()
    gate = admitted(c,body_hash=True)
    seconds = time.monotonic()-begin
    need(set(proof)==set(permitted)==set(audit_opens) and gate['exact_payload_hashes']==len(permitted),
         'NATIVE_ADMISSION_HASH_ACTIVITY_NOT_EXACT')
    need(len(audit_opens)==len(set(audit_opens)),'PREPARED_PAYLOAD_OPENED_MORE_THAN_ONCE')
    need(not any((OWNER/name).exists() for name in ('runs','native_state','VERIFIED.json','compute-001-control','check-001-control')),
         'READ_ONLY_ADMISSION_CREATED_STATE')
    from stage import process_check
    olds = process_check()
    pids = observed_openers(REAL_LOCK)
    disk = os.statvfs(HERE)
    report = {'status':'PASS_NATIVE_MONTHLY_READ_ONLY_ADMISSION_EXACT_HASHES','scope':MONTH,
              'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'bound_control':pin(HERE/'MONTH_CONTROL.json'),
              'observed_current_formal':gate,'native_admission_source':src,'native_empty_plan':c['native_empty_plan'],
              'input_hashes':list(proof.values()),'hash_bytes':sum(r['bytes'] for r in proof.values()),
              'input_open_count':len(audit_opens),'hash_wall_seconds':seconds,
              'prepared_market_binary_payload_decoded':False,'raw_quote_archives_opened':False,
              'old_stopped_processes':olds,'existing_shared_lock_openers_metadata_only':pids,
              'memory_available_bytes':memory_available(),'disk_free_bytes':disk.f_bavail*disk.f_frsize,
              'shared_lock_opened':False,'production_started':False,'formal_write':False}
    print(json.dumps(seal(HERE/'INPUT_AND_NATIVE_ADMISSION.json',report),ensure_ascii=False))


if __name__=='__main__':
    main()
