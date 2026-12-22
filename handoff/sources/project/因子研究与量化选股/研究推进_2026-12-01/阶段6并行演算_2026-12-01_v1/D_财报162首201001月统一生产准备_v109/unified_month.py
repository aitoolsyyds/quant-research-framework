"""Reuse the frozen typed loader, fiscal kernels and D107 writer for one month."""

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType, SimpleNamespace

import pyarrow as pa

H = Path(__file__).resolve().parent
BASE = H.parent
CTL = BASE.parents[1] / '中控' / '新中控接手_2026-12-01'
D96 = BASE / 'D_财报47余额增长完整月池准备_v96'
D107 = BASE / 'D_财报共享依赖列式存储校准_v107'
D96_MANIFEST_SHA = '41e1d692fd451a879ae85aa2b212c6d6cde46c58bc0729b7c98cb5558f928ef1'
CODEC_MANIFEST_SHA = 'cc2db65387b253717de020b57558d1d3e7414af685876b9e6f3f0d8bd3e919c8'
AXIS_SHA = '4a520aa853f4cb9ae40b014ad0b62d929b6e173f5001f3b2cc646b849bdbb321'
CODEC_ACCEPTANCE_SHA = 'e7ae363e2f447c1dc71c26da021a8632901b211033484f5146551c10db834b91'
RELEASE_PATH = CTL / 'D109财报162首201001月实际生产放行_v1.json'
COUNTS = dict(A_ARY_ONLY=28, B_OSAP_MIXED_QUARTER=8, C_JKP_BALANCE_AND_GROWTH=47,
              D_JKP_STRICT4Q_FLOW=75, E_JKP_STRICT4Q_STATISTICS=4)
CHTAX = 'OSAP:2026.10:ChTax'
CAPS = dict(rss_bytes=4 << 30, output_bytes=256 << 20, disk_reserve_bytes=8 << 30,
            prepared_bytes=350760923, prepared_objects=709, threads=2)


def require(ok, why):
    if not ok:
        raise ValueError(why)


def pin(path, expected=None):
    p = Path(path)
    require(p.resolve() == p, 'D109_EXACT_CONTROL_PATH')
    raw = p.read_bytes()
    found = dict(path=str(p), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    if isinstance(expected, str):
        require(found['sha256'] == expected, 'D109_CONTROL_HASH:' + p.name)
    elif expected is not None:
        require(found == expected, 'D109_CONTROL_PIN:' + p.name)
    return found, raw


def load_pin(descriptor, name):
    p, raw = pin(descriptor['path'], descriptor)
    m = ModuleType(name)
    m.__file__ = p['path']
    exec(compile(raw, m.__file__, 'exec'), vars(m))
    return m


def bound_obj(descriptor):
    return json.loads(pin(descriptor['path'], descriptor)[1])


def scope_id(plan):
    return plan['period'], plan['decision_at'], tuple(plan['targets'])


def prepared_pins(plan):
    return [plan['reference_snapshot'], *(r for p in plan['prepared_reads']['parts'] for r in p['files'].values())]


def setup():
    d96, m = pin(D96/'delivery_manifest.json', D96_MANIFEST_SHA)
    tools = load_pin(json.loads(m)['members']['balance.py'], '_d109_balance')
    provider = tools.setup()
    source_rows = bound_obj(provider.pins['D89_sources'])['all_162_individual_rows']
    require(Counter(c['group'] for c in source_rows) == COUNTS, 'D109_EXACT_FIVE_LANES')
    require(len({c['source_id'] for c in source_rows}) == 162, 'D109_UNIQUE_SOURCE_SET')
    numeric = sorted({f for c in source_rows for f in c['effective_numeric_fields'] +
                      c['additional_validated_preparation_fields']})
    require(len(numeric) == 30, 'D109_EXACT_PREPARATION_FIELD_UNION')
    axis_pin, raw = pin(CTL/'财报162全历史资格轴与首月事前样本中控冻结_v1.json', AXIS_SHA)
    axis = json.loads(raw)
    first = bound_obj(axis['first_scope'])['scope']
    qualification = bound_obj(axis['schedule'])['months'][0]
    require(qualification['period']==first['period'] and qualification['decision_at']==first['clock']
            and qualification['eligible_natives']==first['count']
            and qualification['keys_by_group']==first['keys_by_lane']
            and qualification['unknown_outside_required_axis']==210
            and qualification['included_transition_uncertain']==3,'D109_QUALIFICATION_UNKNOWN_CENSUS')
    targets = [f'SHARADAR:{i}' for i in first['eligible_native_ids']]
    plan = dict(provider.plan, period=first['period'], decision_at=first['clock'], targets=targets,
                sources=[c['source_id'] for c in source_rows], operator_cards=source_rows,
                numeric_fields=numeric, expected_keys=first['expected_keys'], prospective_caps=CAPS)
    digest = lambda rows: hashlib.sha256(''.join(n+'\n' for n in rows).encode()).hexdigest()
    require(len(targets) == len(set(targets)) == axis['first_natives'] == 2595 and
            len(targets)*162 == axis['first_keys'] == first['expected_keys'] == 420390 and
            first['clock'] == axis['first_decision_at'] == '2010-02-01T21:00:01+00:00' and
            first['period'] == axis['first_period'] == '201001' and
            digest(targets) == first['ordered_native_sha'] and not axis['actual_production_released'],
            'D109_EXACT_FROZEN_FIRST_AXIS')
    group = provider.bucket.layout(plan)
    require(list(group) == list(range(64)) and
            all((i,len(group[i]),len(group[i])*162,digest(group[i])) ==
                (b['bucket'],b['natives'],b['keys'],b['native_sha']) for i,b in enumerate(first['buckets'])),
            'D109_BUCKET_QUALIFICATION_MEMBERS')
    samples = [f'SHARADAR:{i}' for i in axis['sample_native_ids']]
    require(len(samples) == len(set(samples)) == 18 and set(samples) <= set(targets)
            and axis['sample_cases'] == 2916,'D109_FIXED_INDEPENDENT_SAMPLE')
    pins = prepared_pins(plan)
    require(len(pins) == len({p['path'] for p in pins}) == 709 and
            sum(p['bytes'] for p in pins) == CAPS['prepared_bytes'] and
            len(plan['prepared_reads']['parts']) == 177, 'D109_EXACT_709_PREPARED_PINS')
    codec_acceptance, receipt = pin(CTL/'D107_C108财报列式共享依赖完整无损中控限定验收_v1.json',
                                   CODEC_ACCEPTANCE_SHA)
    rc = json.loads(receipt)
    require(rc['all_rows_independently_expanded'] and rc['independent_mismatches'] == 0 and
            rc['keys'] == 419580 and not rc['capacity_full_history_pass'], 'D109_CODEC_ACCEPTANCE_SCOPE')
    codec_manifest, raw = pin(D107/'execution_code_manifest.json', CODEC_MANIFEST_SHA)
    codec_pin = json.loads(raw)['members']['fiscal_codec.py']
    codec = load_pin(codec_pin,'_d109_frozen_columnar_codec')
    mixed = load_pin(provider.pins['D94_dimensions_loader'],'_d109_frozen_mixed')
    stack = provider.stack(plan)
    for card in source_rows:
        stored=stack.d51.base.UNITS[card['source_id']]
        require(stored['parameters']==card['source_parameters'] and stored['components']==['raw_exact'],
                'D109_REGISTERED_PARAMETERS_OR_COMPONENT_DRIFT')
    public = dict(axis=axis_pin, first_scope=axis['first_scope'], D96_manifest=d96,
                  provider_dependencies=provider.pins, codec_manifest=codec_manifest,
                  codec=codec_pin, codec_acceptance=codec_acceptance)
    return SimpleNamespace(provider=provider, mixed=mixed, stack=stack, plan=plan,
                           pins=pins, codec=codec, public=public, samples=samples,
                           qualification=qualification)


def known_future(row, signal):
    if row['clock'] is not None:
        return row['clock'] > signal
    f, q, e = row['fact'], row['quality'], row['source_evidence']
    return (row['filing'] is not None and row['filing'] > signal.date() and
            f['public_date'] == row['filing'] and q['date'] == q['domain__date'] == 0
            and e['source_key_context_equal'])


def prepare(runtime, plan, reader, origin, cap):
    """Bind once, retain visible or unresolved evidence, and discard provably future rows."""
    k = runtime.stack
    signal = datetime.fromisoformat(plan['decision_at'])
    excluded = Counter()

    def grouped(native, tables, evidence, sessions, mode):
        by_report, diagnostic = k.bridge.grouped_index(native, tables, evidence, sessions, mode)
        for reports in by_report.values():
            for key, rows in list(reports.items()):
                kept = [r for r in rows if not known_future(r, signal)]
                excluded['report_version_links'] += len(rows) - len(kept)
                if kept:
                    reports[key] = kept
                else:
                    del reports[key]
        for n, rows in diagnostic.items():
            diagnostic[n] = [r for r in rows if not known_future(r, signal)]
            excluded['diagnostic_rows'] += len(rows) - len(diagnostic[n])
        return by_report, diagnostic

    provider = runtime.provider
    bridge = SimpleNamespace(**(vars(k.bridge) | {'grouped_index': grouped}))
    during_load = SimpleNamespace(**(vars(k) | {'bridge': bridge}))
    data = provider.load_pool(plan, reader, during_load, origin, cap)
    data.query_scope = scope_id(plan)
    data.pruned_future = dict(excluded)
    return data


def annual_view(k, data, native, decision):
    diagnostics = [r for r in data.diagnostics.get(native, ())
                   if r['source_evidence']['selection_state'] != 'PRESERVED_ARQ']
    known_axis_unknown = []
    for r in diagnostics:
        e = r['source_evidence']
        cs = e['candidate_native_states']
        same = r['decoded_native_id'] == native or (
            r['decoded_native_id'] is None and len(cs) == 1 and cs[0]['current_snapshot_ticker_match'] is True)
        known = r['clock'] <= decision if r['clock'] else r['filing'] is None or r['filing'] <= decision.date()
        if same and known and r['state'] != k.native.BOUND and not any(
                d == 'ARY' for d, p in k.native.report_keys(r['dim'], r['rp'], e, e['source_key_context_equal'])):
            known_axis_unknown.append(r['ordinal'])
    reports = {}
    for (dim, rp), rows in data.reports.get(native, {}).items():
        if dim == 'ARY':
            kept = [r for r in rows if r['source_evidence']['selection_state'] != 'PRESERVED_ARQ']
            if kept:
                reports[dim,rp] = kept
    return SimpleNamespace(**(vars(data)|dict(reports={native:reports}, diagnostics={native:diagnostics},
         uncertain_report_axis={native:sorted(set(known_axis_unknown))} if known_axis_unknown else {})))


def mixed_stack(runtime):
    k = runtime.stack
    d92 = runtime.provider.d92
    context = lambda native,d51: runtime.mixed.quarter_context(native,d51,k.bridge.context_class)
    calculate = d92.clone(k.bridge.calculate,context_class=context)
    return SimpleNamespace(**(vars(k)|{'bridge':SimpleNamespace(**(vars(k.bridge)|{'calculate':calculate}))}))


def calculate_native(runtime, plan, data, origin, native, mixed=None):
    """The existing exact math sees only its approved lane's report domain."""
    require(data.query_scope == scope_id(plan) and native in plan['targets'], 'D109_WRONG_SCORE_CACHE')
    d92 = runtime.provider.d92
    k = runtime.stack
    k_mixed = mixed if mixed is not None else mixed_stack(runtime)
    session = datetime.fromisoformat(plan['decision_at'])
    by_group = {g:[c['source_id'] for c in plan['operator_cards'] if c['group']==g] for g in COUNTS}
    rows = []
    emit = lambda n, result: rows.extend(result)
    def request(src):
        return dict(plan,targets=[native],sources=src)
    d92.calculate_pool(request(by_group['A_ARY_ONLY']), k, annual_view(k,data,native,session),origin,emit)
    runtime.mixed.calculate_mixed(request(by_group['B_OSAP_MIXED_QUARTER']),k_mixed,data,origin,emit,d92)
    d92.calculate_pool(request([s for g in list(COUNTS)[2:] for s in by_group[g]]),k,data,origin,emit)
    require(len(rows)==len(plan['sources']) and {r['source_id'] for r in rows}==set(plan['sources']),
            'D109_NATIVE_FULL_UNIQUE_KEYSET')
    return rows


def write_output(runtime, plan, data, origin, out, event):
    d92 = runtime.provider.d92
    kb = runtime.provider.bucket
    codec = runtime.codec
    mixed = mixed_stack(runtime)
    global_digest = hashlib.sha256()
    global_states = Counter()
    commits = []
    targets = kb.layout(plan)
    cards = {c['source_id']:c for c in plan['operator_cards']}
    budget = kb.Budget(out, CAPS, d92)
    for bucket, natives in targets.items():
        if origin=='REAL':
            require(shutil.disk_usage(out).free>=CAPS['disk_reserve_bytes'],'D109_8GIB_FREE_RESERVE')
        event(dict(event='BUCKET_STARTED', bucket=bucket, natives=len(natives)))
        dest = out/f'bucket={bucket:02d}'
        pending = dest.with_name(dest.name+'.pending')
        require(not pending.exists() and not dest.exists(), 'D109_EXCLUSIVE_BUCKET')
        encoder = codec.Encoder()
        keys = set()
        states = Counter()
        digest = hashlib.sha256()
        want = kb.keys_for(plan,natives)
        signal = datetime.fromisoformat(plan['decision_at'])
        samples = 0
        for i,native in enumerate(natives):
            records = calculate_native(runtime,plan,data,origin,native,mixed)
            for record in records:
                row = json.loads(d92.jsonline(record))
                key = codec.key(row)
                card = cards[row['source_id']]
                require(key in want and key not in keys and row['origin']==origin and
                        row['signal_available_at']==plan['decision_at'] and
                        row['actual_published_at'] is row['actual_available_at'] is None and
                        row['source_version']==card['source_version'] and row['project_version']==card['project_version']
                        and row['unit_basis']==card['output_unit']
                        and row['parameters']==card['source_parameters']
                        and row['state'] in ('FINITE','SOURCE_NULL','HELD','REJECTED')
                        and (row['state']=='FINITE')==(row['raw_exact'] is not None),
                        'D109_ROW_KEY_CLOCK_UNITS')
                if row['state']=='FINITE':
                    require(datetime.fromisoformat(row['latest_input_available_at'])<=signal,
                            'D109_FUTURE_DEPENDENCY')
                raw = codec.line(row)
                digest.update(raw)
                global_digest.update(raw)
                encoder.add(row)
                keys.add(key)
                states[row['state']]+=1
                samples += int(native in runtime.samples)
            if i%8==0:
                budget.check()
        require(keys==want and states.total()==len(want),'D109_BUCKET_CARDINALITY')
        codec.write_tables(pending,encoder)
        del encoder

        files={}
        def verified(path):
            spec, raw = pin(path)
            spec['path']=str(dest/path.name)
            files[path.stem]=spec
            return raw
        decoded=codec.Decoder(codec.read_tables(pending,verified))
        readback=hashlib.sha256()
        replay=set()
        for row in decoded.rows():
            readback.update(codec.line(row))
            replay.add(codec.key(row))
        del decoded
        require(replay==keys and readback.hexdigest()==digest.hexdigest(),
                'D109_ALL_FIELDS_ORDERED_D107_ROUNDTRIP')
        receipt=dict(status='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED',bucket=bucket,period=plan['period'],
                     decision_at=plan['decision_at'],origin=origin,keys=len(keys),samples=samples,
                     states=dict(states),key_sha256=kb.key_digest(keys),typed_rows_sha256=digest.hexdigest(),files=files)
        d92.write_json(pending/'commit.json',receipt)
        budget.check()
        if origin=='REAL':
            require(shutil.disk_usage(out).free>=CAPS['disk_reserve_bytes'],'D109_8GIB_FREE_RESERVE')
        pending.rename(dest)
        commits.append(pin(dest/'commit.json')[0])
        global_states.update(states)
        event(dict(event='BUCKET_COMMITTED',bucket=bucket,keys=len(keys),paths=files))
    return dict(buckets=commits, keys=global_states.total(), states=dict(global_states),
                typed_rows_sha256=global_digest.hexdigest(), rss_bytes=d92.rss())


def inspect_run(out):
    """Stat/hash committed control only. Interrupted files stay on disk for diagnosis."""
    committed=[]
    pending=[]
    for b in sorted(out.glob('bucket=*')):
        if b.name.endswith('.pending') or not (b/'commit.json').is_file():
            pending.append(str(b))
        else:
            p, raw = pin(b/'commit.json')
            entry=json.loads(raw)
            require(entry['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED' and
                    all(Path(f['path']).parent==b and Path(f['path']).stat().st_size==f['bytes']
                        for f in entry['files'].values()),'D109_COMMIT_STAT_DRIFT')
            committed.append(dict(commit=p,keys=entry['keys']))
    return dict(committed=committed,committed_keys=sum(c['keys'] for c in committed),
                pending=pending,payloads_decoded=0,prepared_reads=0,automatic_resume=False)


def authorize(args, runtime):
    require(args.release==RELEASE_PATH and args.release_sha256 and args.out is not None
            and args.out.resolve()==args.out and args.out.parent==H,'D109_RELEASE_PATH_REQUIRED')
    auth, raw = pin(args.release,args.release_sha256)
    r=json.loads(raw)
    current, compiled = pin(H/'CODE_READY.json')
    frozen = json.loads(compiled)
    delivery=bound_obj(frozen['manifest'])
    for p in delivery['members'].values():
        pin(p['path'],p)
    require(r['status']=='ROOT_RELEASED_D109_EXACT_FIRST_MONTH_CORRECTNESS_ONLY'
            and r['code_ready']==current and r['axis']==runtime.public['axis']
            and r['codec_acceptance']==runtime.public['codec_acceptance']
            and r['out']==str(args.out) and r['caps']==CAPS and r['period']==runtime.plan['period']
            and r['decision_at']==runtime.plan['decision_at'] and r['keys']==420390
            and r['sample_keys']==2916 and r['prepared_passes']==1 and r['effects'] is False,
            'D109_RELEASE_SCOPE_MISMATCH')
    ready=r['independent_ready']
    rp=Path(ready['path'])
    require(rp.name=='EXPECTED_READY.json' and rp.is_relative_to(BASE) and
            rp.parent.name.startswith('C_') and 'v109' in rp.parent.name and ready['bytes']<65536,
            'D109_INDEPENDENT_READY_METADATA_ONLY')
    meta=bound_obj(ready)
    plan=runtime.plan
    keys=runtime.provider.bucket.keys_for(plan,runtime.samples)
    sample_sha=hashlib.sha256(json.dumps(sorted(keys),separators=(',',':')).encode()).hexdigest()
    require((meta['status'],meta['keys'],meta['source_count'],meta['native_count'],
             meta['period'],meta['decision_at'],meta['expected_key_sha256'],meta['effects']) ==
            ('C109_FIXED_201001_INDEPENDENT_EXPECTATIONS_READY',2916,162,18,plan['period'],
             plan['decision_at'],sample_sha,False),'D109_INDEPENDENT_READY_KEYS')
    return auth,ready


def run(runtime, auth, ready, out):
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    require(shutil.disk_usage(H).free>=CAPS['disk_reserve_bytes']+CAPS['output_bytes'],'D109_DISK_RESERVE')
    out.mkdir()
    d92=runtime.provider.d92
    plan=runtime.plan
    independent_dir=Path(ready['path']).parent
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            if Path(os.fsdecode(args[0])).is_relative_to(independent_dir):
                raise ValueError('D109_INDEPENDENT_ANSWER_BODY_PROHIBITED')
    sys.addaudithook(audit)
    with (out/'ledger.jsonl').open('xb') as f:
        def note(e):
            f.write(d92.jsonline(e))
            f.flush()
        reader=d92.PreparedReader(runtime.pins,note,CAPS['prepared_bytes'])
        note(dict(event='START',pid=os.getpid(),release=auth,independent_ready=ready))
        print('D109_RUN',os.getpid(),flush=True)
        try:
            data=prepare(runtime,plan,reader,'REAL',CAPS['rss_bytes'])
            require(len(reader.seen)==709 and reader.bytes==CAPS['prepared_bytes'],'D109_EXACT_ONCE_READBACK')
            print('D109_PROVIDER',len(reader.seen),reader.bytes,d92.rss(),flush=True)
            note(dict(event='PROVIDER_READY',counts=data.counts,future=data.pruned_future,rss_bytes=d92.rss()))
            def progress(e):
                note(e)
                if e['event']=='BUCKET_COMMITTED':
                    print('D109_BUCKET',e['bucket'],e['keys'],flush=True)
            result=write_output(runtime,plan,data,'REAL',out,progress)
            require(result['keys']==420390 and len(result['buckets'])==64 and
                    sum(bound_obj(p)['samples'] for p in result['buckets'])==2916,'D109_ALL_201001_AND_SAMPLE_KEYS')
            result.update(status='COMPUTED_NOT_INDEPENDENTLY_COMPARED',period=plan['period'],clock=plan['decision_at'],
                          pid=os.getpid(),prepared_objects=709,prepared_bytes=reader.bytes,original_source_reads=0,
                          independent_answer_reads=0,effects=0,threads=[pa.cpu_count(),pa.io_thread_count()])
            d92.write_json(out/'result.json',result)
            note(dict(event='COMPLETE',keys=result['keys']))
        except BaseException as failure:
            note(dict(event='FAILED_NO_AUTOMATIC_REREAD',error=repr(failure),prepared_started=len(reader.seen),
                      prepared_returned_bytes=reader.bytes,rss_bytes=d92.rss(),progress=inspect_run(out)))
            raise


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=('plan','inspect','real'))
    p.add_argument('--out', type=Path)
    p.add_argument('--release', type=Path)
    p.add_argument('--release-sha256')
    args=p.parse_args()
    if args.mode=='inspect':
        print(json.dumps(inspect_run(args.out),ensure_ascii=False,indent=2))
        return
    runtime=setup()
    if args.mode=='plan':
        summary=dict(period=runtime.plan['period'],decision_at=runtime.plan['decision_at'],keys=420390,
                     sources=runtime.plan['sources'],natives=runtime.plan['targets'],sample_natives=runtime.samples,
                     provider_fields=runtime.plan['numeric_fields'],prepared=runtime.pins,caps=CAPS,
                     qualification=runtime.qualification,
                     keys_sha256=runtime.provider.bucket.key_digest(runtime.provider.bucket.keys_for(
                         runtime.plan,runtime.plan['targets'])),public=runtime.public)
        print(json.dumps(summary,ensure_ascii=False,indent=2))
        return
    auth,ready=authorize(args,runtime)
    run(runtime,auth,ready,args.out)


if __name__=='__main__':
    main()
