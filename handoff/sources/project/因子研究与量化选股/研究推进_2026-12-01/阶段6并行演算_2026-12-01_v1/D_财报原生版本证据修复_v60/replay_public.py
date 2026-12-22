"""Replay the original 18 and 810-key public suites with one frozen load."""
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import types

import pyarrow as pa
import runner

H=Path(__file__).resolve().parent
B=H.parent
D58=B/'D_财报162真实供给候选_v58'
D59=B/'D_财报162四锚点计算接入_v59'
SHA59='644209bac4957559872928532bd91be07550dc9fc09703e5d935d9ae384dde46'
CONTROLS=[]

def signed_source(folder,name,expected):
    manifest=folder/'delivery_manifest.json'
    raw=manifest.read_bytes()
    assert hashlib.sha256(raw).hexdigest()==expected
    path=folder/name
    pin=next(r for r in json.loads(raw)['files'] if r['path']==str(path))
    data=runner.signed_bytes(path,pin)
    CONTROLS.extend([(str(manifest),len(raw)),(str(path),len(data))])
    return data

def public_module(name,path,raw,target_dir):
    m=types.ModuleType(name)
    m.__file__=str(path)
    exec(compile(raw,str(path),'exec'),m.__dict__)
    return m

def integrated_check(suite,native,d51):
    units={f:d51.base.UNIT_FIELDS.copy() for f in d51.base.FIELD_UNION}
    ts,e,cl,names=suite.make(tuple(units),special=[('bad','2022-11-01',0,Decimal(999))])
    altered=deepcopy(e)
    row=next(r for r in altered if r[native.ORD]==names['bad'])
    row['candidate_native_states'][0]['snapshot_currency']=None
    setup=dict(origin='ARTIFICIAL',complete_native_catalogs=suite.S[:2])
    request=suite.req([suite.CASH],suite.PERIODS[1:],suite.S[:2])
    observed=runner.calculate(native,d51,ts,altered,cl,request,units,**setup)[0]
    report=observed[0]
    assert report['state']=='HELD' and report['raw_value'] is None
    variants=[v for x in report['used'] for v in x['source_ref'].get('used_versions',())
              if v['parquet_physical_ordinal']==names['bad']]
    assert variants and all(v['vintage_binding_state']=='HELD_SNAPSHOT_CURRENCY_UNBOUND'
        and v['modeled_version_clock']=='2022-11-02T21:00:00+00:00' for v in variants)
    assert observed[1]['raw_value']==Fraction(27,179)
    before=suite.req([suite.CASH],(('202211','2022-11-01T21:00:00+00:00'),),suite.S[:1])
    earlier=runner.calculate(native,d51,ts,altered,cl,before,units,**setup)[0][0]
    assert earlier['raw_value']==Fraction(25,169)
    return dict(state=report['state'],reason=report['reason'],later_ordinal=names['bad'],
                preserved_newest_evidence=variants,earlier_raw_exact=earlier['raw_exact'],
                unaffected_native_raw_exact=observed[1]['raw_exact'])

def main():
    print('START D60 SHARED PUBLIC REPLAY',os.getpid(),flush=True)
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    d58=signed_source(D58,'test_native_shape.py',runner.H58)
    d59=signed_source(D59,'public_test.py',SHA59)
    selected=H/'selection'
    full=H/'full_call'
    selected.mkdir()
    full.mkdir()
    active=runner.bootstrap()
    n,d51,_,_=active
    # Load the two frozen harnesses only. Bind them to the same active native
    # bridge and already verified frozen computational dependency.
    select=public_module('d60_original18',D58/'test_native_shape.py',d58,selected)
    select.n=n
    select.H=selected
    select.load_frozen=lambda: d51
    select.READ_BYTES=runner.READ_BYTES
    select.READS=runner.READS
    select.main()
    compressed_write=runner.write_rows
    def write_compact(path,rows):
        if path.suffix=='.ndjson':
            path=path.with_suffix('.ndjson.gz')
        return compressed_write(path,rows)
    runner.write_rows=write_compact
    runner.bootstrap=lambda:active
    public=public_module('d60_original810',D59/'public_test.py',d59,full)
    os.chdir(full)
    try:
        public.main()
        proof=integrated_check(public,n,d51)
    finally:
        os.chdir(H)
    a=json.loads((selected/'public_test_result.json').read_bytes())
    b=json.loads((full/'public_test_result.json').read_bytes())
    assert len(a['checks'])==18 and len(b['checks'])==28 and b['keys']==810
    obj=dict(status='PASS_ORIGINAL18_AND_FULL810_PLUS_ACTUAL_BRIDGE_REGRESSION',pid=os.getpid(),
        selection_count=18,full_key_count=810,full_check_count=28,complete_full_result_relative='full_call/artificial_outputs.ndjson.gz',
        report=proof,metered_project_control=runner.READ_BYTES+sum(n for p,n in CONTROLS),
        frozen_test_source_reads=CONTROLS,real_input_reads=0,real_formula_calls=0)
    (H/'replay_result.json').write_text(json.dumps(obj,indent=2)+'\n')
    print(json.dumps({k:v for k,v in obj.items() if k not in ('report','frozen_test_source_reads')}),flush=True)

if __name__=='__main__':
    main()
