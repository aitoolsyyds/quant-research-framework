"""One authorized repeat of the frozen scope, with durable checkpoint and readback."""
from datetime import date,datetime,timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
import os
from pathlib import Path
import pickle
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
sys.path.insert(0,str(ROOT))
from prespec import need,pin,read,wire

OUT=HERE/'actual_201001_retry'
PLAN='37142d543148ec91f34f563592ede2a6281b8a0b20442e08805ddaf5ecbaf85c'
SOURCE='d363171fb545669fd47ff2500ee1c34a13e12d87a8c0d5e219ebcb796a45e6f4'
FAILURE='576458a79de672660047fd8b16f9a06e3560e30e63cc0825c1384edab59b1e7a'
SINGLE=29746379


def durable(path,data):
    draft=path.with_name(path.name+'.pending')
    with draft.open('xb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    need(draft.read_bytes()==data,'OWNED_WRITE_BYTE_READBACK')
    os.link(draft,path)
    draft.unlink()
    return pin(path,data)


def serial(a):
    if isinstance(a,dict):
        return {k:serial(v) for k,v in a.items()}
    if isinstance(a,(list,tuple)):
        return [serial(v) for v in a]
    if isinstance(a,(date,datetime)):
        return a.isoformat()
    if isinstance(a,(Decimal,Fraction)):
        return str(a)
    return a


def atomic_json(path,obj):
    raw=wire(obj)
    need(json.loads(raw)==obj,'EXACT_JSON_OUTPUT_SHAPE')
    if path.name=='EXPECTED_READY.json':
        for k in ('strict_rows','conditional_diagnostic_not_adopted','full_reference_census'):
            member=obj[k]
            got=json.loads(read(member))
            need((len(got)==48 if k!='full_reference_census' else len(got)==17),'PREFLIGHT_EXPECTATION_MEMBERS')
        need(obj['sample_keys']==48 and obj['output_target_keys']==5190 and
             obj['shared_body_bytes']==SINGLE and obj['source_original_reads']==0 and
             (path.parent/'calculated_checkpoint.pkl').is_file(),'COMPLETE_RETRY_PUBLICATION')
    return durable(path,raw)


def checkpoint(out,results,conditional,census,ledger,previous):
    # This owner-only data is written with a separate serializer before JSON publication.
    values=dict(strict=results,conditional=conditional,pool_census=census,read_ledger=ledger,
                original_scope_sha256=PLAN,first_attempt=previous)
    raw=pickle.dumps(values,protocol=5)
    need(len(raw)<16<<20,'RESUME_CHECKPOINT_BOUNDED')
    ref=durable(out/'calculated_checkpoint.pkl',raw)
    atomic_json(out/'CALCULATED_CHECKPOINT.json',dict(checkpoint=ref,strict=len(results),
                diagnostic=len(conditional),nodes=len(census),no_served_EXPECTED_READY=True))
    return ref


def checked_control(path,expected):
    ref=pin(path)
    need(ref['sha256']==expected,'EXACT_PRIOR_CONTROL')
    return ref,json.loads(read(ref))


def runner(previous):
    original=ROOT/'run.py'
    ref=pin(original)
    need(ref['sha256']==SOURCE,'FROZEN_ORIGINAL_INDEPENDENT_ALGORITHM')
    raw=read(ref).decode()
    before="    p1=put(OUT/'strict_expected_rows.json',serial(results))"
    need(raw.count(before)==1,'UNIQUE_POST_CALCULATION_CLOSURE')
    patched=raw.replace(before,'''    completed=save_checkpoint(OUT,results,conditional,census,pin(OUT/'read_ledger.jsonl'),previous_attempt)
'''+before)
    oldready='''          read_ledger=pin(OUT/'read_ledger.jsonl')))'''
    need(patched.count(oldready)==1,'UNIQUE_EXPECTED_READY_FIELDS')
    patched=patched.replace(oldready,'''          read_ledger=pin(OUT/'read_ledger.jsonl'),checkpoint=completed,
          first_attempt=previous_attempt,cumulative_shared_body_bytes=59492758,
          cumulative_shared_body_open_events=1422)))''')
    m=ModuleType('_history2_second_attempt_frozen_algorithm')
    m.__file__=str(original)
    m.save_checkpoint=checkpoint
    m.previous_attempt=previous
    exec(compile(patched,str(original),'exec'),vars(m))
    m.OUT=OUT
    m.serial=serial
    m.put=atomic_json
    return m


def public(out):
    x={'value':[Decimal('1.1234567891234567890123456789'),Fraction(209,15),None],
       'evidence':(date(2010,1,29),{'latest_input':datetime(2010,2,1,21,tzinfo=timezone.utc),
               'negative_zero':Decimal('-0.0'),'state':'SOURCE_NULL','raw':None})}
    obj=serial(x)
    expect={'value':['1.1234567891234567890123456789','209/15',None],
       'evidence':['2010-01-29',{'latest_input':'2010-02-01T21:00:00+00:00',
               'negative_zero':'-0.0','state':'SOURCE_NULL','raw':None}]}
    need(obj==expect and pickle.loads(pickle.dumps(x,protocol=5))==x,'DECIMAL_FRACTION_TIMING_NULL_EXACT')
    ref=atomic_json(out/'serializer_prebody_result.json',obj)
    need(json.loads(read(ref))==expect and not (out/'serializer_prebody_result.json.pending').exists(),'ATOMIC_FIXTURE_READBACK')
    return ref


def main():
    scope,plan=checked_control(ROOT/'PRESPECIFIED_READY.json',PLAN)
    prior,first=checked_control(ROOT/'serialization_repair_v2/first_attempt_receipt.json',FAILURE)
    need(first['exit']==1 and first['source_original_reads']==0 and first['shared_body_bytes']==SINGLE
         and first['all_shared_files_verified_once']==711 and plan['shared_bytes']==SINGLE and
         len(plan['sample_keys'])==48 and not OUT.exists(),'EXACT_ONCE_ADDITIONAL_ORIGINAL_SCOPE')
    need(all(os.environ.get(k)=='2' for k in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS',
                    'MKL_NUM_THREADS','NUMEXPR_NUM_THREADS','VECLIB_MAXIMUM_THREADS')),'EXACT_TWO_THREADS')
    m=runner(prior)
    fixture=public(HERE)
    print(json.dumps(dict(pid=os.getpid(),prebody=fixture,real_open_limit=SINGLE)),flush=True)
    m.main(Path(scope['path']))


if __name__=='__main__':
    main()
