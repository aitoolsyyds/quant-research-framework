"""Eight-date qualification-only execution using B123, D65 and C86."""
import argparse
from datetime import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import shutil
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
CTL = NUM.parents[1]/'中控/新中控接手_2026-12-01'
B = NUM/'B_技术265逐日三态资格公共准备_v123'
D = NUM/'D_资格节点边界与压缩预算修复_v65'
ROOT_ADOPTION = CTL/'B123_C122日度模型时钟与八日资格范围中控采用_v1.json'
PUBLIC = {
 ROOT_ADOPTION:'abbc78be312b70a40155b914f77ca77ea6483e4fd13481f1d4327bea1a5d5fd6',
 B/'delivery_manifest.json':'ef367f1bfda028c0e156599b7d433f4d06ac2c77e54f2921fd5af3c5fcb650b1',
 B/'pilot_35_44_readset_template.json':'936b0bdadb7e37b2286c1821b0529fc485b5d3abe5e52d69471d9decc90f0b87',
 D/'delivery_manifest.json':'846c5c8a9a5a92081f8668dfa7b19d8c624c1b0eab7cd67cab53af2226f5043b',
}
CAPS = dict(prepared_bytes=1657022, control_bytes=32<<20, inflate_bytes=64<<20,
            output_bytes=16<<20, rss_bytes=1<<30, reserve_bytes=8<<30, threads=2)
DATES = ('2010-01-28','2010-01-29','2010-02-01','2020-12-29','2020-12-30','2020-12-31','2021-01-04','2021-01-05')
ANCHOR = {'2010-01-28':('201001','month_end'), '2010-01-29':('201001','next_session'),
          '2020-12-30':('202012','month_end'), '2020-12-31':('202012','next_session')}


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def wire(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def pin(p):
    with p.open('rb') as h:
        return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.file_digest(h,'sha256').hexdigest())


def control(path, expected, ledger):
    need(path.is_absolute() and path.resolve()==path, 'canonical control')
    size=path.stat().st_size
    need(sum(p['bytes'] for p in ledger)+size <= CAPS['control_bytes'], 'control cap')
    raw=path.read_bytes()
    desc=dict(path=str(path),bytes=len(raw),sha256=digest(raw))
    if isinstance(expected,dict):
        need(all(desc[k]==expected[k] for k in desc),f'control pin {path.name}')
    else:
        need(desc['sha256']==expected,f'control hash {path.name}')
    ledger.append(desc)
    return raw


def module(path, desc, name, ledger):
    mod=ModuleType(name)
    mod.__file__=str(path)
    sys.modules[name]=mod
    exec(compile(control(path,desc,ledger),str(path),'exec'),vars(mod))
    return mod


def setup(ledger):
    controls={p:json.loads(control(p,h,ledger)) for p,h in PUBLIC.items()}
    adopted=controls[ROOT_ADOPTION]
    scope_pin=adopted['unified_pilot']
    scope=json.loads(control(Path(scope_pin['path']),scope_pin,ledger))
    need(tuple(adopted['observations'])==tuple(x['observation_session'] for x in scope['dates'])==DATES
         and scope['recommended_phases']['phase_1_eligibility_once']['full_candidate_positions']==168416
         and adopted['qualification_asof']=='next_XNAS_close'
         and adopted['score_at']=='next_XNAS_close_plus_one_second', 'adopted exact scope')
    b_manifest=controls[B/'delivery_manifest.json']
    b_path=B/'daily_qualification.py'
    b_pin=next(row for row in b_manifest['files'] if row['path']==str(b_path))
    b=module(b_path,b_pin,'_c123_b123',ledger)
    d_members=controls[D/'delivery_manifest.json']['members']
    rules=module(D/'qualification.py',d_members['qualification.py'],'_c123_d65_qualification',ledger)
    old=sys.modules.get('qualification')
    sys.modules['qualification']=rules
    try:
        io_helper=module(D/'materialize.py',controls[D/'delivery_manifest.json']['members']['materialize.py'],
                         '_c123_d65_materialize_functions',ledger)
    finally:
        if old is None:
            sys.modules.pop('qualification',None)
        else:
            sys.modules['qualification']=old
    p=controls[B/'pilot_35_44_readset_template.json']
    expect=p['existing_prepared_files_once']
    need(expect==scope['recommended_phases']['phase_1_eligibility_once']['prepared_pins'], 'source pin drift')
    needed=set(expect)-{'compressed_prepared_intervals','independent_monthly_anchor_bits'}
    need(needed=={'engine','predicate','calendar','canonical_v2_1'},'exact read roles')
    inflated=p['d65_inflate_control']
    proof=json.loads(control(Path(inflated['path']),inflated,ledger))
    need(proof['source_pin']==expect['compressed_prepared_intervals'] and
         proof['inflated_exact_bytes']==37947763 and proof['gzip_members_verified']==1 and
         proof['crc_and_isize_verified_by_zlib'] is True,'inflate proof')
    adopted_prices=adopted['price_calibration_dates']
    expected_anchor={int(x['bucket']):x['accepted_20201231_eligible_ids']
                     for x in p['crosscheck_20201231']['targets']}
    return b, rules, io_helper, scope['dates'], p, proof, expect, expected_anchor, adopted_prices


def compare_anchor(axes, reference, period, role):
    import numpy as np
    raw_ids=reference['ids']
    native=axes['native']
    positions={int(n):i for i,n in enumerate(raw_ids)}
    need(len(positions)==len(native)==len(raw_ids) and set(positions)==set(map(int,native)),
         'anchor native identity')
    order=np.array([positions[int(k)] for k in native],dtype=np.int64)
    pos=list(reference['periods']).index(period)
    state=axes['state'][0]
    for name,code in [('eligible',1),('unknown',2)]:
        bits=np.unpackbits(reference[f'{role}_{name}'][pos],bitorder='little')[:len(raw_ids)][order]
        need(np.array_equal(bits,state==code),f'A66 {period} {role} {name} differs')
    return dict(period=period,role=role,compared_native_count=len(native),states=['eligible','unknown','excluded_by_complement'])


def directory_size(out):
    return sum(p.stat().st_size for p in out.iterdir() if p.is_file())


def atomic_json(path,obj):
    draft=path.with_suffix('.pending')
    with draft.open('xb') as h:
        h.write(wire(obj)+b'\n')
    os.link(draft,path)
    draft.unlink()


def materialize(out, b, consumer, q, rows, appointments, anchor_test, anchor_expected, *, rss):
    import numpy as np
    members=[]
    expected_total=0
    for task,(axes,index) in b.qualification_batches(q,appointments):
        observation=task['observation_session']
        files={k:out/f'{observation}.{ext}' for k,ext in [('array','npz'),('index','json')]}
        commit=out/f'{observation}.commit.json'
        need(not any(x.exists() for x in (*files.values(),commit)),'date already published or partially written')
        a66=anchor_test(observation,axes)
        with files['array'].with_suffix('.pending').open('xb') as h:
            np.savez_compressed(h,**axes)
        draft=files['array'].with_suffix('.pending')
        os.link(draft,files['array'])
        draft.unlink()
        atomic_json(files['index'],index)
        with np.load(files['array'],allow_pickle=False) as copied:
            reconstructed={k:copied[k] for k in copied.files}
        need(set(reconstructed)==set(axes) and all(np.array_equal(reconstructed[k],v) for k,v in axes.items()),
             'serialized full three-state/evidence mismatch')
        provider=consumer.PreparedRosterProvider(reconstructed,json.loads(files['index'].read_bytes()),
                    [task['qualification_node']],rows,origin=q.origin,
                    roster_locator=str(files['array']),index_locator=str(files['index']))
        pops=b.price_bucket_states(provider,task,[35,44])
        counts=index['dates'][0]['counts']
        expected_total+=len(axes['native'])
        need(len(axes['native'])==21052 and sum(counts.values())==21052,'whole native census')
        if anchor_expected and observation=='2020-12-31':
            need({k:d['eligible'] for k,d in pops.items()}=={k:tuple(v) for k,v in anchor_expected.items()},
                 'C92 exact anchor bucket IDs')
        reports={}
        for bucket,states in pops.items():
            reports[str(bucket)]={k:{'ids':v,'count':len(v),'ids_sha256':digest(wire(v))}
                                  for k,v in states.items()}
            reports[str(bucket)]['price_component_slots_if_separately_released']=len(states['eligible'])*316
        ready=dict(observation_session=observation,decision_session=task['decision_session'],
                   qualification_asof_at=task['qualification_asof_at'],score_at=task['score_at'],
                   actual_published_at=None,actual_available_at=None,counts=counts,anchors=a66,buckets=reports,
                   candidate_positions=len(axes['native']),files={k:pin(v) for k,v in files.items()})
        atomic_json(commit,ready)
        members.append(pin(commit))
        need(directory_size(out)+(256<<10)<=CAPS['output_bytes'] and rss()<=CAPS['rss_bytes'],
             'run budget')
        print(f'C123_ROSTER_DATE {observation} positions={len(axes["native"])}',flush=True)
    need(len(members)==len(appointments) and expected_total==len(appointments)*21052,'complete date axis')
    return dict(dates=len(members),candidate_positions=expected_total,commits=members)


def main():
    import numpy as np
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release',required=True,type=Path)
    parser.add_argument('--release-sha256',required=True)
    args=parser.parse_args()
    controls=[]
    reads=[]
    authority=json.loads(control(args.release.resolve(),args.release_sha256,controls))
    ready_path=HERE/'CODE_READY.json'
    pre=json.loads(control(ready_path,authority['code_ready'],controls))
    manifest=json.loads(control(HERE/'delivery_manifest.json',pre['manifest'],controls))
    control(Path(__file__).resolve(),manifest['members']['entry.py'],controls)
    frozen_readset=json.loads(control(HERE/'readset.json',authority['readset'],controls))
    b, rules, d, exact, p, proof, inputs, anchor_counts, prices=setup(controls)
    need(authority['status']=='ROOT_RELEASED_C123_EIGHT_DAY_QUALIFICATION_ONLY' and
         frozen_readset['files_once']==inputs and
         authority['readset']==pre['readset'] and authority['caps']==CAPS and
         authority['observations']==list(DATES) and authority['candidate_positions']==168416 and
         authority['two_A66_anchor_months']==['201001','202012'] and authority['effects'] is False and
         authority['price_computation'] is False,'exact release boundary')
    out=Path(authority['out'])
    need(out.is_absolute() and out.parent==HERE and out.resolve()==out and not out.exists(),
         'exclusive new run; no overwrite or automatic resume')
    need(shutil.disk_usage(HERE).free>=CAPS['reserve_bytes']+CAPS['output_bytes'], 'reserve space')
    forbidden=set(x['path'] for x in p['reference_sources_trace_only_never_open'])
    allowed={v['path'] for v in inputs.values()}
    # Budget project code/controls actually opened through imports, and forbid unrelated payloads.
    tracked=[]
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path=Path(os.fsdecode(args[0]))
        if not path.is_absolute() or not path.is_relative_to(NUM.parents[2]):
            return
        if str(path) in forbidden or (path.suffix in ('.parquet','.npz','.gz','.zip','.arrow')
             and str(path) not in allowed and not path.is_relative_to(out)):
            raise ValueError('out-of-scope payload')
        if path.is_file() and str(path) not in allowed and not path.is_relative_to(out):
            tracked.append((str(path),path.stat().st_size))
            need(sum(x[1] for x in tracked)+sum(x['bytes'] for x in controls)<=CAPS['control_bytes'],'actual control cap')
    sys.addaudithook(audit)
    out.mkdir()
    atomic_json(out/'STARTED.json',dict(pid=os.getpid(),observations=DATES,started_at=datetime.now().astimezone().isoformat()))
    print(f'C123_ROSTER_START pid={os.getpid()}',flush=True)
    def take(key,cat):
        return d.file_once(inputs[key],cat,reads)
    try:
        payload_roles=('compressed_prepared_intervals','independent_monthly_anchor_bits')
        need(sum(inputs[k]['bytes'] for k in payload_roles)==CAPS['prepared_bytes'],'prepared size')
        raw={k:take(k,'control') for k in ('engine','predicate','canonical_v2_1','calendar')}
        rows=b.calendar_rows(raw['calendar'])
        apps=list(b.schedule(rows,DATES))
        clean=lambda seq:[{k:x[k] for k in ('observation_session','decision_session','qualification_asof_at','score_at','qualification_node')} for x in seq]
        need(clean(apps)==clean(exact),'adopted appointments differ')
        roster_consumer=b.consumer()
        roster_payload=take(payload_roles[0],'prepared')
        anchor_payload=take(payload_roles[1],'prepared')
        payload=d.inflate_prepared(roster_payload,proof['inflated_exact_bytes'],cap=CAPS['inflate_bytes'])
        locations={Path(x['path']).name:x for x in p['reference_sources_trace_only_never_open']}
        backend=rules.bind_engine(raw['engine'],raw['predicate'],inputs['canonical_v2_1']['path'],
                  json.loads(raw['canonical_v2_1']),json.loads(payload),raw['calendar'],locations)
        del payload,roster_payload
        need(d.rss()<=CAPS['rss_bytes'],'pre-query RSS')
        q=rules.Qualification(backend,origin='REAL',source_pins=locations,
                             trusted_nodes=[x['qualification_node'] for x in apps])
        reference_checks=[]
        with np.load(io.BytesIO(anchor_payload),allow_pickle=False) as anchors:
            def anchor(observation,axes):
                if observation not in ANCHOR:
                    return None
                result=compare_anchor(axes,anchors,*ANCHOR[observation])
                reference_checks.append(result)
                return result
            result=materialize(out,b,roster_consumer,q,rows,apps,anchor,anchor_counts,rss=d.rss)
        need(result['candidate_positions']==168416 and len(reference_checks)==4,'eight dates and four anchor lanes')
        need(len(reads)==6 and all(x['exact_match'] for x in reads) and
             sum(x['bytes'] for x in reads if x['category']=='prepared')==CAPS['prepared_bytes'],'exact one-open input ledger')
        read_controls=sum(p['bytes'] for p in controls)+sum(s for _,s in tracked)+sum(i['bytes'] for i in reads if i['category']=='control')
        need(read_controls<=CAPS['control_bytes'],'aggregate control cap')
        atomic_json(out/'READY.json',dict(**result,status='C123_QUALIFICATION_ONLY_READY',pid=os.getpid(),origin='REAL',
                    caps=CAPS,peak_rss_bytes=d.rss(),body_reads=reads,control_reads=controls,
                    observed_import_control_reads=tracked,control_bytes=read_controls,anchors=reference_checks,
                    price_days_for_separate_release=prices,effects=False,formula_calls=0))
        print('C123_ROSTER_DONE 8 dates 168416 candidates',flush=True)
    except BaseException as exc:
        atomic_json(out/'FAILURE.json',dict(pid=os.getpid(),class_name=type(exc).__name__,reason=str(exc),
                    body_reads=reads,completed=[pin(p) for p in sorted(out.glob('*.commit.json'))],
                    peak_rss_bytes=d.rss(),automatic_retry=False,effects=False))
        raise


if __name__=='__main__':
    main()
