"""Use the frozen v2 math and durable storage with the two prepared monthly DTOs."""
from collections import Counter
from datetime import datetime
from decimal import Decimal,localcontext
from fractions import Fraction
import gzip
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from prepare import HERE, MONTHS, PIPE, V1, SHARED, SNAPSHOT, require, sha, wire
import month_dto

V2=PIPE/'history2_checkpoint_runtime_v2'
sys.path.insert(0,str(V2))
import phases as v2
from typed import unpack
from locators import LocatorSets, LocatorReader, verify_capture_site
from runtime import atomic, pin, write

PREP=HERE/'real_wave_input_v1'
OUT=HERE/'real_wave_calc_v1'
CAP=dict(rss_bytes=2<<30,max_total_bytes=128<<20,disk_reserve_bytes=8<<30)
TOTAL={'201002':5180,'201003':5148}


def out_write(name,data):
    root=OUT
    folder=root/name[0]
    folder.mkdir(exist_ok=True)
    result=folder/name[1]
    require(not result.exists(),'NO_COMMITTED_OVERRIDE')
    v2.stream_typed(result,data,root,CAP)
    return pin(result)


def ctx():
    data=PREP/'READY.json'
    ready=json.loads(data.read_bytes())
    require(ready['months']==list(MONTHS) and ready['keys_prespecified']==10328 and ready['samples_prespecified']==96,
            'EXACT_201002_03_INPUT_READY')
    proof=(PREP/'WAVE_WITNESSES.jsonl.gz').read_bytes()
    ref=ready['members']['WAVE_WITNESSES.jsonl.gz']
    proof_sha=sha(proof)
    require(proof_sha==ref['sha256'] and len(proof)==ref['bytes'],'EXACT_WAVE_PROOF')
    o=v2.Owned(V1)
    manifest=json.loads(o.by_name(SHARED/'manifest.json'))
    parts=json.loads(o.by_name(SHARED/'part_index.json'))['parts']
    refs=json.loads(gzip.decompress(o.take(manifest['members']['reference_evidence.json.gz'])))
    calendar=o.take(manifest['members']['session_calendar.csv.gz'])
    require(len(parts)==177 and not refs['no_certified_absence'],'NATIVE_ROLE_SCOPED_ONLY')
    adapter,entry,c_run=v2.locals_for_real()
    proofs=[]
    with gzip.GzipFile(fileobj=io.BytesIO(proof)) as f:
        for line in f:
            w=json.loads(line)
            if w['status']!=adapter.ABSENT:
                continue
            require(w['snapshot_file_id']==SNAPSHOT and not w['visible_or_unresolved']
                    and w['scope']=='FIXED_PURCHASED_SNAPSHOT_ONLY','EXACT_WITNESS_SCOPE')
            proofs.append(adapter.Proof(w['native'],w['node'],w['role'],adapter.own_at(w['model_asof']),
                              tuple(w['months']),SNAPSHOT,
                              f'WAVE_WITNESS:{proof_sha}:{w["node"]}:{w["native"]}:{w["role"]}:{w["evidence_sha"]}'))
    book=adapter.ProofBook(proofs,SNAPSHOT,'REAL')
    return o,parts,refs,calendar,adapter,entry,c_run,book


def expected():
    o,parts,refs,calendar,ad,entry,c_run,book=ctx()
    from oracle import Panel, qualified_notices
    pre=v2.scope('real')['old_math']
    p=Path(pre['path'])
    math=v2.load_module(p,'_wave_c24_independent',p.read_bytes(),pre)
    sessions=c_run.select_sessions(calendar)
    notices=qualified_notices(refs['notices'],*sessions)
    shared=None
    ledger={}
    for p in MONTHS:
        dto,index,arrays=month_dto.load(PREP,p)
        for j,(key,slot) in enumerate(index['nodes'].items()):
            slot['matrix_row']=j
        index.update(delayed={'matrix_row':18},output_ids=dto['task']['output_ids'])
        panel=Panel(index,arrays,notices,math)
        if shared is None:
            for pid,part in sorted(parts.items()):
                c_run.insert(panel,pid,part,o,sessions)
                v2.limits_stage(OUT,CAP)
            shared=panel.data,panel.unknown,panel.unscoped
        else:
            panel.data,panel.unknown,panel.unscoped=shared
        independent=entry.independent_reference(panel,book,snapshot=SNAPSHOT,origin='REAL')
        sample=[(s,sid) for _,s,sid,_ in dto['coordinates']['sample_keys']]
        rows,audit=independent.calculate(dto['task'],sample)
        require(len(rows)==48 and {v2.row_key(x) for x in rows}==set(map(tuple,dto['coordinates']['sample_keys'])),
                'EXACT_48_MONTHLY_EXPECTATIONS')
        ledger[p]=out_write(('expected',p+'.json'),dict(rows=rows,audit=audit))
        del panel,independent,arrays,rows,audit
        print(wire(dict(phase='EXPECTED_MONTH_COMMITTED',period=p,pid=os.getpid(),
                        states=ledger[p])).decode().strip(),flush=True)
    write(OUT/'EXPECTED_READY.json',dict(members=ledger,rows=96,pid=os.getpid(),owned_opens=len(o.opened)))


def compute():
    require((OUT/'EXPECTED_READY.json').is_file(),'EXPECTED_BEFORE_CALCULATION')
    import pyarrow as pa
    import pyarrow.parquet as pq
    o,parts,refs,calendar,ad,entry,c_run,book=ctx()
    ctor,month,service,legacy,math=entry.producer_runtime(book)
    pre=legacy['prepared_readset']
    pilot=v2.fixed(Path(pre['path']),pre['sha256'])
    ctl=service.BoundReader(dict(prepared_bytes=0,control_bytes=16<<20))
    core=service.components(pilot,ctl.read)
    sessions=core.d57.calendar(calendar)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    orch=legacy['code']['orchestrator']
    verify_capture_site(Path(orch['path']).read_bytes(),orch['sha256'])
    provider=None
    ledger={}
    normal=math.run
    for p in MONTHS:
        dto,index,arrays=month_dto.load(PREP,p)
        roster=v2.frozen_roster(service,index,arrays,sessions)
        if provider is None:
            provider=ctor(core,roster,sessions,refs['master'],refs['routes'],refs['notices'],input_snapshot=SNAPSHOT)
            for pid,record in parts.items():
                typed=tuple(pq.read_table(pa.BufferReader(o.take(record['files'][k])),use_threads=False)
                            for k in ('facts','quality','keys'))
                provider.append_tape(pid,typed,*record['ordinal_range'])
                v2.limits_stage(OUT,CAP)
            require(len(provider.ordinal_part)==180986,'ARCHIVE_SINGLE_INDEX_CENSUS')
        else:
            require(roster.positions==provider.roster.positions,'PERSISTENT_NATIVE_INDEX_SCOPE')
            provider.roster=roster
        loc=LocatorSets()
        math.run=ad.clone(normal,sorted=loc.capture)
        rows,audit=month(dto['task'],provider)
        require(len(rows)==TOTAL[p],'FULL_MONTH_OUTPUT_SIZE')
        packed=loc.freeze(rows)
        del rows
        ledger[p]=dict(rows=out_write(('compute',p+'.rows.json'),packed),
                       audit=out_write(('compute',p+'.audit.json'),audit))
        del audit,packed,loc,arrays
        print(wire(dict(phase='COMPUTE_MONTH_COMMITTED',period=p,pid=os.getpid(),count=TOTAL[p])).decode().strip(),flush=True)
    write(OUT/'COMPUTE_COMMIT.json',dict(members=ledger,rows=10328,pid=os.getpid(),owned_opens=len(o.opened)))


def member(p,ref):
    b=p.read_bytes()
    require(dict(bytes=len(b),sha256=sha(b))==ref,'COMMITTED_OUTPUT_DIGEST')
    return unpack(json.loads(b))


def check():
    expected=json.loads((OUT/'EXPECTED_READY.json').read_bytes())
    actual=json.loads((OUT/'COMPUTE_COMMIT.json').read_bytes())
    summary={}
    diffs=[]
    for p in MONTHS:
        dto,_,_=month_dto.load(PREP,p)
        task=dto['task']
        ex=member(OUT/'expected'/f'{p}.json',expected['members'][p])['rows']
        got=member(OUT/'compute'/f'{p}.rows.json',actual['members'][p]['rows'])
        evidence=LocatorReader(got)
        native={v2.row_key(r):r for r in got['rows']}
        keys={(p,s,k,task['clock']) for k in task['output_ids'] for s in (v2.MEAN,v2.RD)}
        require(native.keys()==keys and len(keys)==len(got['rows'])==TOTAL[p],'ALL_REAL_TYPED_KEYS')
        require({v2.row_key(r) for r in ex}==set(map(tuple,dto['coordinates']['sample_keys'])) and len(ex)==48,'FROZEN_48_COORDINATES')
        states=Counter()
        for k,r in native.items():
            evidence.index(r)
            st=r['value_status']
            v=r['raw_value']
            at=r['latest_input_available_at']
            at=at if isinstance(at,datetime) else datetime.fromisoformat(at)
            require(st in ('FINITE','HELD','SOURCE_NULL','REJECTED') and
                    (isinstance(v,Decimal) and v.is_finite() if st=='FINITE' else v is None)
                    and r['origin']=='REAL' and r['actual_available_at'] is r['actual_published_at'] is None
                    and r['source_version']==v2.SOURCE_VERSION
                    and (r['base_project_version'],r['unit_basis'])==v2.D38_WIRE[k[1]]
                    and r['project_version']==r['base_project_version']+'+'+ad_profile()
                    and at.utcoffset() is not None and at<=datetime.fromisoformat(k[3]),'REAL_WIRE_CLOCK_ORIGIN')
            states[(k[1],st)]+=1
        finite=0
        for e in ex:
            k=v2.row_key(e)
            r=native[k]
            if (r['value_status'],r['reason'])!=(e['value_status'],e['reason']):
                diffs.append(dict(key=k,expected=[e['value_status'],e['reason']],actual=[r['value_status'],r['reason']]))
            elif e['value_status']=='FINITE':
                finite+=1
                if k[1]==v2.MEAN:
                    ok=Fraction(e['expected'])==Fraction(r['raw_exact_rational_diagnostic'])
                else:
                    with localcontext() as ctx:
                        ctx.prec=100
                        x=Decimal(e['expected'])
                        ok=abs(x-r['raw_value'])<=Decimal('1e-10')+Decimal('1e-8')*abs(x)
                if not ok:
                    diffs.append(dict(key=k,reason='NUMERIC_INDEPENDENT_DIFFERENCE'))
        summary[p]=dict(rows=TOTAL[p],samples=48,finite_compared=finite,
                        states=[dict(source=k[0],status=k[1],n=v) for k,v in sorted(states.items())])
    write(OUT/'COMPARISON_READY.json',dict(status='CHECKED' if not diffs else 'DIFFERENCES',report=summary,
              differences=diffs,original_financial_source_reads=0,pid=os.getpid(),effects=False))
    if diffs:
        raise SystemExit(3)


def ad_profile():
    return 'HISTORY2_STRICT_FIXED_SNAPSHOT_WITNESS_CANDIDATE_V1'


def main():
    if len(sys.argv)>1:
        {'expected':expected,'compute':compute,'check':check}[sys.argv[1]]()
        return
    OUT.mkdir()
    start=time.monotonic()
    ledger=[]
    for phase in ('expected','compute','check'):
        cmd=[sys.executable,'-B',str(Path(__file__).resolve()),phase]
        before=time.monotonic()
        with (OUT/f'{phase}.log').open('xb') as log:
            p=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT)
            print(wire(dict(phase=phase,pid=p.pid)).decode().strip(),flush=True)
            code=p.wait()
        ledger.append(dict(phase=phase,pid=p.pid,exit=code,elapsed_seconds=time.monotonic()-before))
        atomic(OUT/'NATIVE.json',wire(dict(total_seconds=time.monotonic()-start,phases=ledger)))
        if code:
            raise SystemExit(code if code>0 else 128-code)


if __name__=='__main__':
    main()
