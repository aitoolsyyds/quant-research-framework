"""Prepared fiscal pilot entry. Test imports only public code; REAL requires adopted receipt."""
from argparse import ArgumentParser
from bisect import bisect_right
from collections import Counter
from contextlib import contextmanager
import csv
from datetime import date,datetime
from decimal import Decimal
from fractions import Fraction
import gzip
import hashlib
import importlib.util
from importlib.machinery import SourceFileLoader
import io
import json
import os
from pathlib import Path
import resource
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import bridge

H=Path(__file__).resolve().parent
B=H.parent
ROOT=B.parents[2]
CTL=B.parent.parent/'中控/新中控接手_2026-12-01'
D58=B/'D_财报162真实供给候选_v58'
D57=B/'D_财报四锚点事实质量物化_v57'
D51=B/'D_财报非依赖通知解除修复_v51'
D49=B/'D_财报162跨日期人工输入适配_v49'
B36=B/'B_REAL财报162共享接入_v36'
H58='e6976a1824ccc5f895ae4615256e69633ed4db9212eaa816c7ed3a32107befdc'
H57='267ef9f97c3aa43182215c0bbda2cf882341e9983e6b3b8cc8399a7df81d55fc'
H51='6be28f7cbae737c796087a6bcba12cb466a47199b9739b1861878679f7517f98'
CAP=32<<20
AUTH_PREPARED_BYTES=1_403_273
ALLOWED={D49/'delivery_manifest.json',D49/'adapter.py',D49/'input_code_evidence.json',
         D51/'delivery_manifest.json',D51/'adapter.py',D58/'delivery_manifest.json',
         D58/'native_supply.py',D58/'proposed_real_call_contract.json',D57/'delivery_manifest.json',
         B36/'bridge.py',B36/'public_metadata_checkpoint/index.json',
         B/'B_财报162输出单位边界_v43/unit_mapping.json'}
PUBLIC_COPY=set()
READS=Counter()
READ_BYTES=0
SETUP=False

def check(ok,reason):
    if not ok:
        raise ValueError(reason)

def sha(raw):return hashlib.sha256(raw).hexdigest()

def signed_bytes(path,pin):
    body=path.read_bytes()
    check((len(body),sha(body))==(pin['bytes'],pin['sha256']),f'D60_BOUND_INPUT_MISMATCH:{path}')
    return body

def permit_hook(event,args):
    global READ_BYTES
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(ROOT) or p.is_relative_to(ROOT/'.venv-qlib') or p.is_relative_to(H):
        return
    if p not in ALLOWED:
        raise ValueError(f'D60_INPUT_OUTSIDE_DECLARED_READSET:{p}')
    n=p.stat().st_size
    check(READ_BYTES+n<=CAP,'D60_TOTAL_LOCAL_READ_CAP')
    READS[str(p)]+=1
    READ_BYTES+=n

def pinmanifest(path,expected=None):
    raw=path.read_bytes()
    check(expected is None or sha(raw)==expected,f'D60_PINNED_MANIFEST_MISMATCH:{path}')
    return {str((path.parent/x['path']).resolve()):x for x in json.loads(raw)['files']},sha(raw)

def load(path,pin,name):
    data=signed_bytes(path,pin)
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec)
    sys.modules[name]=module
    exec(compile(data,str(path),'exec'),module.__dict__)
    return module

@contextmanager
def pure_source_loading():
    original=SourceFileLoader.get_code
    def pure_code(loader,name):
        source=Path(loader.path).resolve()
        if source.is_relative_to(ROOT) and not source.is_relative_to(ROOT/'.venv-qlib'):
            return compile(source.read_bytes(),str(source),'exec')
        return original(loader,name)
    SourceFileLoader.get_code=pure_code
    try:
        yield
    finally:
        SourceFileLoader.get_code=original

def calculate(*args,**kwargs):
    with pure_source_loading():
        return bridge.calculate(*args,**kwargs)

def bootstrap(active_manifest=None):
    global SETUP
    if not SETUP:
        sys.addaudithook(permit_hook)
        SETUP=True
    m58,_=pinmanifest(D58/'delivery_manifest.json',H58)
    m51,_=pinmanifest(D51/'delivery_manifest.json',H51)
    evidence=json.loads((D49/'input_code_evidence.json').read_bytes())
    ALLOWED.update(Path(p) for p in evidence['control_pins'])
    ALLOWED.update(Path(p['path']) for p in evidence['B36_public_verified'])
    public_cache=json.loads((B36/'public_metadata_checkpoint/index.json').read_bytes())
    PUBLIC_COPY.update(Path(p['local_path']) for p in public_cache if Path(p['original_path']) in ALLOWED
                       and Path(p['original_path']).suffix in ('.py','.json'))
    ALLOWED.update(PUBLIC_COPY)
    with pure_source_loading():
        active=H/'native_supply.py'
        if active_manifest is None:
            raw=active.read_bytes()
            active_pin={'bytes':len(raw),'sha256':sha(raw)}
        else:
            active_pin=active_manifest[str(active)]
        n=load(active,active_pin,'_d60_native')
        d51=load(D51/'adapter.py',m51[str(D51/'adapter.py')],'_d59_d51_selector')
    path=D58/'proposed_real_call_contract.json'
    c=json.loads(signed_bytes(path,m58[str(path)]))
    check(len({s['source_id'] for s in c['sources']})==len(d51.base.SOURCES)==162,'D60_SOURCE_SET_SIZE')
    check({s['source_id'] for s in c['sources']}==set(d51.base.SOURCES),'D60_SOURCE_SET_DRIFT')
    for s in c['sources']:
        u=d51.base.UNITS[s['source_id']]
        check((s['source_version'],s['project_version'],s['component_id'],s['output_unit'])
              ==(u['source_version'],u['project_version'],u['components'][0],u['output_unit']),
              'D60_SOURCE_VERSION_UNIT_CONTRACT_DRIFT')
    return n,d51,c,m58[str(path)]['sha256']

def receipt_gate(obj,d60_pin,d58_contract_pin):
    check(obj.get('status')=='D60_FISCAL162_REAL_PILOT_RELEASED' and
          obj.get('D60_manifest_sha256')==d60_pin and obj.get('D58_contract_sha256')==d58_contract_pin and
          obj.get('D57_manifest_sha256')==H57 and obj.get('expected_keys')==2592 and
          obj.get('prepared_input_bytes')==AUTH_PREPARED_BYTES and obj.get('effect_tests_authorized') is False,
          'D60_REAL_SCOPE_REQUIRES_EXACT_CONTROLLER_ADOPTION')

def sessions_from_gzip(data):
    rows=csv.DictReader(io.StringIO(gzip.decompress(data).decode('utf-8-sig')))
    name=next((word for word in ('session_date','date','session') if word in rows.fieldnames),rows.fieldnames[0])
    axis=[(date.fromisoformat(r[name]),datetime.fromisoformat(r['close'])) for r in rows]
    return tuple(zip(*axis,strict=True))

def generic_notices(raw,sessions):
    ds,ts=sessions
    out=[]
    for note in raw['selected']:
        native=note['snapshot_notice_native_id']
        if native is None:
            continue
        f=note['source_fields']
        when=date.fromisoformat(f['filing_date'])
        at=bisect_right(ds,when)
        if at==len(ds):
            continue
        check('SHARADAR:'+f['permaticker']==native,'D60_NOTICE_IDENTITY_SCOPE_CONFLICT')
        out.append(dict(native_id=native,filing_day=when,available_at=ts[at].isoformat(),
                      locator='D55:NOTICE:'+str(note['source_csv_record_number'])))
    return out

def write_rows(path,rows):
    def encoder(x):
        if isinstance(x,(Fraction,Decimal)):
            return str(x)
        raise TypeError(type(x))
    def lines(stream,target):
        for row in rows:
            line=json.dumps(row,default=encoder,separators=(',',':'),ensure_ascii=False)
            stream.write((line+'\n').encode())
            check(target.tell()<16<<20,'D60_OUTPUT_CAP')
    with path.open('xb') as target:
        if path.suffix=='.gz':
            with gzip.GzipFile(filename='',fileobj=target,mode='wb',mtime=0) as stream:
                lines(stream,target)
        else:
            lines(target,target)
        check(target.tell()<16<<20,'D60_FINAL_OUTPUT_CAP')

def real(release_path,run):
    # Validate the external adoption before even permitting prepared data opens.
    check(release_path.resolve().parent==CTL,'D60_RECEIPT_FROM_CONTROLLER_DIRECTORY_REQUIRED')
    ALLOWED.add(release_path.resolve())
    check(run.resolve().parent==H and not run.exists(),'D60_OWN_OUTPUT_DIRECTORY_REQUIRED')
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    m60,tag=pinmanifest(H/'delivery_manifest.json')
    path=H/'runner.py'
    signed_bytes(path,m60[str(path)])
    path=H/'bridge.py'
    signed_bytes(path,m60[str(path)])
    native,d51,contract,contract_sha=bootstrap(m60)
    receipt=release_path.read_bytes()
    receipt_gate(json.loads(receipt),tag,contract_sha)
    pinmanifest(D57/'delivery_manifest.json',H57)
    inputs=[*contract['physical_inputs'],*contract['reference_inputs']]
    check(sum(x['bytes'] for x in inputs)==AUTH_PREPARED_BYTES and len(inputs)==8,'D60_PREPARED_EXACT_READSET')
    ALLOWED.update(Path(x['path']).resolve() for x in inputs)
    run.mkdir()
    (run/'started.json').write_text(json.dumps(dict(pid=os.getpid(),receipt_sha=sha(receipt)))+'\n')
    packets={Path(pin['path']).name:signed_bytes(Path(pin['path']),pin) for pin in inputs}
    tables=tuple(pq.read_table(pa.BufferReader(packets[x])) for x in
        ('candidate_facts.parquet','candidate_field_quality.parquet','candidate_clock.parquet'))
    evidence=[json.loads(line) for line in packets['identity_clock_notice.ndjson'].splitlines()]
    sessions=sessions_from_gzip(packets['XNAS_alias_schedule_1971_2026.csv.gz'])
    # All actual D55 notices are scope-only. No exact field/period or
    # correction locator is manufactured from a generic provider notice.
    scope=generic_notices(json.loads(packets['notice_candidates.json']),sessions)
    requests=[dict(source_id=s['source_id'],period_id=a['period_id'],security_id=sid,
                    signal_at=a['primary_decision_at']) for a in contract['anchors']
                    for sid in a['security_ids'] for s in contract['sources']]
    result,diag=calculate(native,d51,tables,evidence,sessions,requests,
      {field:d51.base.UNIT_FIELDS.copy() for field in d51.base.FIELD_UNION},
      origin='REAL',scope_notices=scope)
    key=lambda r:(r['source_id'],r['period_id'],r['security_id'],r['component_id'])
    check(len(result)==2592 and {key(r) for r in result}==set(map(tuple,contract['expected_keys'])),
          'D60_REAL_OUTPUT_KEY_DRIFT')
    mismatched=[o for o in evidence if any(s['requested_native_id']!=o['decoded_native_id']
                                            for s in o['candidate_native_states'])]
    check(len(mismatched)==113,'D60_NATIVE_MISMATCH_PRESERVATION')
    no_native=[r for r in result if r['security_id']=='SHARADAR:114116' and r['period_id']=='201801']
    check(len(no_native)==162 and all(r['state']=='HELD' for r in no_native),'D60_114116_SCOPE')
    write_rows(run/'pilot_rows.ndjson.gz',result)
    write_rows(run/'unbound_native_diagnostics.ndjson.gz',mismatched)
    total_output=sum(p.stat().st_size for p in run.iterdir())
    check(total_output<16<<20,'D60_TOTAL_OUTPUT_CAP')
    r=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    check(r<1<<30,'D60_RSS')
    (run/'result.json').write_text(json.dumps(dict(diag,source_input_bytes=AUTH_PREPARED_BYTES,
       local_input_bytes=READ_BYTES,rss=r,source_outside_prepared_reads=0,labels_effects=0),indent=2)+'\n')

def main():
    ap=ArgumentParser(description=__doc__)
    ap.add_argument('--release',required=True,type=Path)
    ap.add_argument('--out',required=True,type=Path)
    args=ap.parse_args()
    real(args.release,args.out)

if __name__=='__main__':
    main()
