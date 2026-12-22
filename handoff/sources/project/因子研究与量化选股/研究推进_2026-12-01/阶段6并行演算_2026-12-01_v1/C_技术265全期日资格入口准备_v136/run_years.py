"""Qualification only. Real execution requires a separate exact readset release."""
import argparse
from collections import Counter
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType

import numpy as np
from yearly import need, pin, put, write_year

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
PILOT=NUM/'C_技术265八日资格实际入口准备_v123'
ADOPTED=CTL/'B123_C122日度模型时钟与八日资格范围中控采用_v1.json'
PILOT_SHA='03440b7571eecda66c7686130f6ddc5b804a9da83582ce65c26af187fbc3591c'


def load_pilot():
    """Verify the existing pilot source before reusing its bounded bootstrap."""
    p=PILOT/'entry.py'
    raw=p.read_bytes()
    ref=dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
    need(ref['sha256']==PILOT_SHA,'EXACT_OLD_PUBLIC_BOOTSTRAP')
    module=ModuleType('_c136_c123')
    module.__file__=str(p)
    exec(compile(raw,str(p),'exec'),vars(module))
    return module,ref


def annual(epochs):
    days=[d['observation_session'] for d in epochs]
    need(len(days)==4024 and days==sorted(set(days)) and (days[0],days[-1])==('2010-01-04','2025-12-31'),
         'EXACT_4024_OBSERVATION_AXIS')
    need(epochs[-1]['decision_session']=='2026-01-02'
         and epochs[-1]['qualification_asof_at']=='2026-01-02T21:00:00+00:00'
         and epochs[-1]['score_at']=='2026-01-02T21:00:01+00:00','EXACT_2026_TAIL_CLOCK')
    out={}
    for x in epochs:
        need(x['actual_published_at'] is None and x['actual_available_at'] is None
             and x['strict_known_at_proven'] is False,'NO_INTRADAY_DISCLOSURE_CLAIM')
        out.setdefault(x['observation_session'][:4],[]).append(x)
    need(list(out)==[str(y) for y in range(2010,2026)],'EXACT_16_YEARS')
    return out


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release',required=True,type=Path)
    parser.add_argument('--release-sha256',required=True)
    a=parser.parse_args()
    need(a.release.is_absolute() and a.release.parent==CTL and a.release.resolve()==a.release,'CONTROLLER_RELEASE')
    control_reads=[]
    payload_reads=[]
    h,boot=load_pilot()
    control_reads.append(boot)
    release=json.loads(h.control(a.release,a.release_sha256,control_reads))
    release_ref=control_reads[-1]
    ready_path=HERE/'CODE_READY.json'
    ready=json.loads(h.control(ready_path,release['code_ready'],control_reads))
    need(release['code_ready']==control_reads[-1],'EXACT_CODE_READY_ROLE')
    manifest=json.loads(h.control(HERE/'delivery_manifest.json',ready['manifest'],control_reads))
    for name in ('run_years.py','yearly.py'):
        h.control(HERE/name,manifest['members'][name],control_reads)
    study=json.loads(h.control(HERE/'historical_plan.json',ready['historical_plan'],control_reads))
    need(release['historical_plan']==ready['historical_plan'] and boot==study['c123_entry'] and
         release['status']=='ROOT_RELEASED_C136_QUALIFICATION_ONLY' and release['effects'] is False and
         release['price_calls'] is False and release['caps']==study['proposed_caps'],'EXACT_ARTIFACT_AND_SCOPE')
    cap=release['caps']
    axis_ref=study['public_axis']
    epochs=json.loads(h.control(Path(axis_ref['path']),axis_ref,control_reads))['epochs']
    timetable=annual(epochs)
    years=release['years']
    need(years and years==sorted(set(years)) and all(y in timetable for y in years),'AUTHORIZED_YEARS')
    need(release['candidate_positions']==sum(len(timetable[y]) for y in years)*21052,'EXACT_RELEASE_CENSUS')
    b,rules,d,_,template,proof,inputs,_,_=h.setup(control_reads)
    need(inputs==study['physical_input_pins'] and inputs==release['physical_input_pins'],'EXACT_SIX_INPUT_PINS')
    out=Path(release['out'])
    need(out.parent==HERE and out.is_absolute() and out.resolve()==out and not out.exists(),'EXCLUSIVE_RUN_FOLDER')
    need(shutil.disk_usage(HERE).free>=cap['reserve_bytes']+min(len(years)*cap['year_output_bytes'],cap['total_output_bytes']),
         'FREE_SPACE_PRECHECK')
    out.mkdir()
    commits=[]
    anchors_out=[]
    allowed={r['path'] for r in inputs.values()}
    forbidden={r['path'] for r in template['reference_sources_trace_only_never_open']}
    tracked=[]

    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0]))
        if not p.is_absolute() or not p.is_relative_to(NUM.parents[2]):
            return
        if str(p) in forbidden or (p.suffix in ('.parquet','.npz','.gz','.zip','.arrow')
                                  and str(p) not in allowed and not p.is_relative_to(out)):
            raise ValueError('OUT_OF_SCOPE_BODY')
        if p.is_file() and str(p) not in allowed and not p.is_relative_to(out):
            tracked.append((str(p),p.stat().st_size))
            need(sum(s for _,s in tracked)+sum(x['bytes'] for x in control_reads)<=cap['control_bytes'],'CONTROL_CAP')
    sys.addaudithook(audit)
    put(out/'STARTED.json',dict(pid=os.getpid(),release=release_ref,years=years,effects=False))
    print(f'C136_QUALIFICATION_START pid={os.getpid()}',flush=True)

    def take(name,category):
        return d.file_once(inputs[name],category,payload_reads)

    try:
        roles=('engine','predicate','canonical_v2_1','calendar')
        raw={r:take(r,'public_control') for r in roles}
        sessions=b.calendar_rows(raw['calendar'])
        rebuilt=list(b.schedule(sessions,[x['observation_session'] for x in epochs]))
        need(rebuilt==epochs,'ALL_MODELED_CLOCKS_INDEPENDENTLY_REBUILT_ON_BOUND_CALENDAR')
        consumer=b.consumer()
        data=take('compressed_prepared_intervals','prepared')
        anchor_payload=take('independent_monthly_anchor_bits','prepared')
        prepared=d.inflate_prepared(data,proof['inflated_exact_bytes'],cap=cap['inflate_bytes'])
        locations={Path(p['path']).name:p for p in template['reference_sources_trace_only_never_open']}
        backend=rules.bind_engine(raw['engine'],raw['predicate'],inputs['canonical_v2_1']['path'],
                    json.loads(raw['canonical_v2_1']),json.loads(prepared),raw['calendar'],locations)
        del prepared,data
        q=rules.Qualification(backend,origin='REAL',source_pins=locations,
                              trusted_nodes=[x['qualification_node'] for y in years for x in timetable[y]])
        need(len(q.native_axis)==21052 and d.rss()<=cap['rss_bytes'],'EXACT_SCOPE_OR_INITIAL_RSS')
        count=Counter()
        with np.load(io.BytesIO(anchor_payload),allow_pickle=False) as known:
            def anchor(task, arrays):
                day=task['observation_session']
                if day in h.ANCHOR:
                    evidence=h.compare_anchor(arrays,known,*h.ANCHOR[day])
                    anchors_out.append(evidence|{'observation':day})
                    return evidence
                return None
            for yr in years:
                appointments=timetable[yr]
                commit,tally=write_year(out,appointments,b.qualification_batches(q,appointments),consumer,sessions,
                                    origin='REAL',expected_axis=21052,approval=release_ref,caps=cap,rss=d.rss,
                                    prior_output=sum(x.stat().st_size for x in out.rglob('*') if x.is_file()),on_date=anchor)
                commits.append(commit)
                count.update(tally)
                print(f'C136_QUALIFICATION_YEAR {yr} positions={sum(tally.values())}',flush=True)
        need(len(payload_reads)==6 and len({r['path'] for r in payload_reads})==6
             and all(r['exact_match'] for r in payload_reads)
             and sum(r['bytes'] for r in payload_reads if r['category']=='prepared')==cap['prepared_bytes'],
             'ONE_READ_PER_ACTUALLY_USED_PIN')
        cbytes=sum(r['bytes'] for r in control_reads+payload_reads if r.get('category')!='prepared')+sum(s for _,s in tracked)
        need(cbytes<=cap['control_bytes'] and sum(count.values())==release['candidate_positions'],'TOTAL_RESOURCE_OR_KEY_SCOPE')
        covered=sum(len(timetable[y]) for y in years)
        need(len(anchors_out)==sum(day[:4] in years for day in h.ANCHOR),'A66_REQUIRED_CROSSCHECKS')
        put(out/'READY.json',dict(pid=os.getpid(),release=release_ref,commits=commits,year_scope=years,
            full_axis_complete=covered==4024,observations=covered,counts=count,candidate_positions=sum(count.values()),
            price_component_slots=count['ELIGIBLE']*316,price_calls=0,effects=False,
            actual_available_at=None,actual_published_at=None,peak_rss=d.rss(),input_reads=payload_reads,
            control_bytes=cbytes,observed_import_reads=tracked,anchors=anchors_out))
    except BaseException as e:
        put(out/'FAILURE.json',dict(pid=os.getpid(),release=release_ref,commits=commits,
            cause=repr(e),reads=payload_reads,automatic_retry=False,effects=False))
        raise


if __name__=='__main__':
    main()
