"""Input-only REAL roster materializer. Run only on independently accepted D63 scope."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time

from qualification import Qualification, bind_engine, checked_history_edge

HERE = Path(__file__).resolve().parent
D63 = HERE.parent / 'D_四锚点参考节点与资格供给_v63'
MIB = 1 << 20
INFLATE_CAP = 64*MIB


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def file_once(pin, category, ledger):
    path = Path(pin['path'])
    if any(r['path']==str(path) for r in ledger):
        raise ValueError('repeated source access')
    before = path.stat()
    if (before.st_size,before.st_mtime_ns) != (pin['bytes'],pin['mtime_ns']):
        raise ValueError(f'input pin stat mismatch: {path}')
    record = dict(path=str(path),category=category,bytes=0,exact_match=False)
    ledger.append(record)
    with path.open('rb') as source:
        raw = source.read(pin['bytes']+1)
    record['bytes'] = len(raw)
    after = path.stat()
    if (len(raw),sha(raw),after.st_size,after.st_mtime_ns) != (
            pin['bytes'],pin['sha256'],before.st_size,before.st_mtime_ns):
        raise ValueError(f'input pin bytes mismatch: {path}')
    record['exact_match'] = True
    return raw


def saved_json(path, value):
    with path.open('x') as target:
        json.dump(value,target,ensure_ascii=False,separators=(',',':'))
        target.write('\n')


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform=='darwin' else 1024)


def by_day(plan):
    days = defaultdict(list)
    scheduled = {n['key']:n for n in plan['nodes']}
    for edge in plan['edges']:
        if edge['use']=='HISTORICAL_RANK' and checked_history_edge(scheduled[edge['node']],scheduled[edge['lag_node']]):
            raise ValueError('declared lag has future asof')
    for node in scheduled.values():
        if node['is_XNAS_roster']:
            days[node['date_key']].append(node)
    if len(days)!=plan['unique_XNAS_state_dates']:
        raise ValueError('node plan date mismatch')
    return days


def materialize(qualification, plan, axis_bytes, out):
    import numpy as np

    days = by_day(plan)
    native = np.array(qualification.native_axis,dtype=np.int64)
    master = np.array(qualification.master_lines,dtype=np.int32)
    status, reasons, exchange, sic, life, transition = [],[],[],[],[],[]
    reason_codes = {}
    records = []
    for day in sorted(days):
        frame = qualification.query_state(day)
        combined = []
        for request in days[day]:
            roster = qualification.for_node(request,frame=frame)
            if not roster['roster_consumable']:
                raise ValueError(f'modeled clock not consumable {request["key"]}')
            combined.append(roster)
        first = combined[0]
        if any((r['eligible'],r['excluded'],r['unknown']) != (
                first['eligible'],first['excluded'],first['unknown']) for r in combined[1:]):
            raise ValueError('date state changed between roles of same date')
        cands=first['candidates']
        status.append(np.array([{'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}[r['state']] for r in cands],dtype=np.uint8))
        for r in cands:
            if r['reason'] not in reason_codes:
                reason_codes[r['reason']]=len(reason_codes)
        reasons.append(np.fromiter((reason_codes[r['reason']] for r in cands),dtype=np.uint8,count=len(native)))
        exchange.append(np.fromiter((r['locators'].get('exchange_line',0) for r in cands),dtype=np.int32,count=len(native)))
        sic.append(np.fromiter((r['locators'].get('sic_line',0) for r in cands),dtype=np.int32,count=len(native)))
        life.append(np.fromiter((r['locators']['life_line'] for r in cands),dtype=np.int32,count=len(native)))
        transition.append(np.packbits(np.fromiter((r['transition_adjacent'] for r in cands),dtype=bool),bitorder='little'))
        summary=dict(date=day,counts=dict(Counter(r['state'] for r in cands)),
                     nodes=[dict(key=r['node'],policy=r['policy'],known_at=r['modeled_known_at']) for r in combined])
        records.append(summary)
        if rss() > 1024*MIB:
            raise ValueError('RSS cap')
    checked = []
    dated = {day:i for i,day in enumerate(sorted(days))}
    with np.load(io.BytesIO(axis_bytes),allow_pickle=False) as axes:
        ids = axes['ids']
        if len(ids)!=len(native) or set(ids.tolist())!=set(native.tolist()):
            raise ValueError('A66 independent axes native mismatch')
        order = {int(x):i for i,x in enumerate(ids)}
        take = np.array([order[i] for i in native],dtype=np.int64)
        periods = list(axes['periods'])
        for p,a in plan['anchors'].items():
            i = periods.index(p)
            for lane,day in [('month_end',a['endpoint']),('next_session',a['delayed_date'])]:
                given=status[dated[day]]
                for name,k in [('eligible',1),('unknown',2)]:
                    expected=np.unpackbits(axes[lane+'_'+name][i],bitorder='little')[:len(ids)][take].astype(bool)
                    if not np.array_equal(expected,given==k):
                        raise ValueError(f'A66 {lane} {p} {name} does not match frozen qualification query')
                checked.append([lane,p,day])
            lookup={int(native[j]) for j in np.flatnonzero(status[dated[a['delayed_date']]]==1)}
            if not set(a['selected_native_ids']) <= lookup or len(lookup)!=a['delayed_eligible_count']:
                raise ValueError('A67 delayed output keys no longer match')
    saved_json(out/'index.json',dict(origin=qualification.origin+'_NATIVE_PREPARED_QUALIFICATION_ONLY',dates=records,
        state_codes={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2},reason_codes=reason_codes,
        source_locator_pins=qualification.source_pins,independent_A66_state_comparisons=checked,
        exact_native_axis_count=len(native),actual_published_at=None,actual_available_at=None,
        selected_targets_are_separate=True,formula_calls=0))
    path=out/'rosters.npz'
    with path.open('xb') as target:
        np.savez_compressed(target,native=native,master_line=master,date=np.asarray(sorted(days),dtype='U10'),
            state=np.stack(status),reason=np.stack(reasons),exchange_line=np.stack(exchange),
            sic_line=np.stack(sic),life_line=np.stack(life),transition_packbits=np.stack(transition))
    if set(p.name for p in out.iterdir())!={'index.json','rosters.npz'}:
        raise ValueError('unexpected output files')
    if sum(p.stat().st_size for p in out.iterdir())+32768 > 16*MIB:
        raise ValueError('output budget with receipt reserve')
    with np.load(path,allow_pickle=False) as reopened:
        if not np.array_equal(reopened['native'],native) or not np.array_equal(reopened['state'],np.stack(status)):
            raise ValueError('roster binary readback changed state or axis')
    return dict(dates=len(days),candidate_rows=len(days)*len(native),anchor_A66_matches=len(checked),
                roster_bytes=path.stat().st_size,roster_sha256=sha(path.read_bytes()))


def inflate_prepared(compressed, expected_bytes, *, cap=INFLATE_CAP):
    if not 0 < expected_bytes <= cap:
        raise ValueError('prepared inflate evidence outside adopted cap')
    with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream:
        payload = stream.read(cap+1)
    if len(payload)>cap:
        raise ValueError('prepared inflate cap')
    if len(payload)!=expected_bytes:
        raise ValueError('prepared inflate exact count mismatch')
    return payload


def run(plan, readset, inflate_evidence, out):
    now=time.monotonic()
    ledger=[]
    receipt=dict(status='FAILED_OR_UNCOMMITTED',pid=os.getpid(),actual_quote_financial_or_formula_reads=0)
    required={'compressed_prepared_intervals','independent_monthly_anchor_bits','canonical_v2_1','calendar','engine','predicate'}
    if set(readset['files_once'])!=required or readset['original_qualification_source_opens']!=0:
        raise ValueError('unexpected prepared production readset')
    expected_inflated = inflate_evidence['inflated_exact_bytes']
    if (inflate_evidence['status']!='EXACT_SINGLE_MEMBER_CRC_VERIFIED'
            or inflate_evidence['gzip_members_verified']!=1
            or inflate_evidence['crc_and_isize_verified_by_zlib'] is not True
            or inflate_evidence['source_pin']!=readset['files_once']['compressed_prepared_intervals']
            or not 0 < expected_inflated <= INFLATE_CAP):
        raise ValueError('unbound prepared inflate evidence')
    if shutil.disk_usage(HERE).free < 8*(1<<30):
        raise ValueError('disk reserve')
    out.mkdir()
    try:
        items=readset['files_once']
        controls={k:file_once(items[k],'control',ledger) for k in ('canonical_v2_1','calendar','engine','predicate')}
        if sum(r['bytes'] for r in ledger)>32*MIB:
            raise ValueError('control cap')
        paths={Path(x['path']).name:x for x in readset['engine_source_reference_only']}
        expected=readset['prepared_payload_exact_bytes']
        if sum(items[k]['bytes'] for k in ('compressed_prepared_intervals','independent_monthly_anchor_bits'))!=expected or expected>2*MIB:
            raise ValueError('prepared I/O bound')
        compressed=file_once(items['compressed_prepared_intervals'],'prepared_payload',ledger)
        axis=file_once(items['independent_monthly_anchor_bits'],'prepared_payload',ledger)
        payload=inflate_prepared(compressed,expected_inflated)
        receipt.update(inflated_bytes=len(payload),inflate_cap=INFLATE_CAP)
        canon=json.loads(controls['canonical_v2_1'])
        backend=bind_engine(controls['engine'],controls['predicate'],items['canonical_v2_1']['path'],
                            canon,json.loads(payload),controls['calendar'],paths)
        del payload,compressed
        if rss()>1024*MIB:
            raise ValueError('RSS cap before qualification query')
        q=Qualification(backend,origin='REAL',source_pins=paths,trusted_nodes=plan['nodes'])
        receipt.update(materialize(q,plan,axis,out))
        receipt['status']='COMPLETE_INPUT_ONLY_WAIT_INDEPENDENT_ACCEPTANCE'
        receipt['actual_exit']=0
    except BaseException as error:
        receipt['actual_exit']=1
        receipt['error']=repr(error)
        raise
    finally:
        receipt.update(actual_reads=ledger,prepared_bytes=sum(r['bytes'] for r in ledger if r['category']=='prepared_payload'),
                       rss_peak=rss(),elapsed_seconds=time.monotonic()-now,at=datetime.now().astimezone().isoformat())
        saved_json(out/'receipt.json',receipt)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out',required=True,type=Path)
    parser.add_argument('--readset-sha256',required=True)
    parser.add_argument('--nodes-sha256',required=True)
    parser.add_argument('--inflate-evidence-sha256',required=True)
    opts=parser.parse_args()
    out=opts.out.resolve()
    if out.parent!=HERE or out.exists():
        raise ValueError('use a new run child of D63')
    binds=[]
    controls = [(D63/'scope/nodes.json',opts.nodes_sha256),
                (D63/'scope/prepared_readset.json',opts.readset_sha256),
                (HERE/'inflate_receipt.json',opts.inflate_evidence_sha256)]
    for path,digest in controls:
        with path.open('rb') as f:
            raw=f.read(4*MIB+1)
        if len(raw)>4*MIB or sha(raw)!=digest:
            raise ValueError(f'frozen control mismatch: {path}')
        binds.append(json.loads(raw))
    for name in ('OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
        os.environ[name]='2'
    import pyarrow as pa
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    run(*binds,out)


if __name__=='__main__':
    main()
