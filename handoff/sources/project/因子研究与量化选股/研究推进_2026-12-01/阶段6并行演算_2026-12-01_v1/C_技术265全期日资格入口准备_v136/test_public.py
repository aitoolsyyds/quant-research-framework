"""Run only public calendar and synthetic D65 fixture against the yearly packer."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import sys

import numpy as np
import run_years as r
from yearly import write_year

h,_=r.load_pilot()
controls=[]
b,rules,d,_,template,proof,pins,_,_=h.setup(controls)
forbidden={x['path'] for x in template['reference_sources_trace_only_never_open']}
forbidden.update(pins[k]['path'] for k in ('compressed_prepared_intervals','independent_monthly_anchor_bits'))
checks=[]


def check(label, is_true):
    if not is_true:
        raise AssertionError(label)
    checks.append(label)


def reject(label, fn, reason):
    try:
        fn()
    except (ValueError,FileExistsError) as err:
        check(label,reason in str(err))
    else:
        raise AssertionError(label)


with TemporaryDirectory(prefix='c136_artificial_') as tmp:
    root=Path(tmp).resolve()

    def restrict(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if str(p) in forbidden or p.suffix in ('.parquet','.arrow','.zip') or (
                  p.suffix=='.npz' and not p.is_relative_to(root)):
                raise AssertionError('REAL BODY NOT IN ARTIFICIAL TEST: '+p.name)
    sys.addaudithook(restrict)
    cfg=json.loads((r.HERE/'historical_plan.json').read_bytes())
    epoch=json.loads(h.control(Path(cfg['public_axis']['path']),cfg['public_axis'],controls))['epochs']
    sessions=b.calendar_rows(h.control(Path(pins['calendar']['path']),pins['calendar'],controls))
    check('public_calendar_reproduces_4024_clock_pairs',list(b.schedule(sessions,[x['observation_session'] for x in epoch]))==epoch)
    check('public_16_year_axis',sum(cfg['expected_candidates'].values())==84713248 and len(r.annual(epoch))==16)
    check('public_last_observation_preserves_2026_clock',epoch[-1]['decision_session']=='2026-01-02')
    sys.path.insert(0,str(h.D))
    try:
        fixture=b.load_frozen(h.D,'test_artificial.py',h.PUBLIC[h.D/'delivery_manifest.json'],'_c136_artificial')
    finally:
        sys.path.pop(0)
    canonical,payload,calendar,loc,rows=fixture.fixture()
    raw={k:h.control(Path(pins[k]['path']),pins[k],controls) for k in ('engine','predicate')}
    backend=rules.bind_engine(raw['engine'],raw['predicate'],fixture.CANON,canonical,payload,calendar,loc)
    apps=list(b.schedule(rows,['2019-12-31','2020-01-02','2020-01-03']))
    q=rules.Qualification(backend,origin='ARTIFICIAL',source_pins=loc,trusted_nodes=[x['qualification_node'] for x in apps])
    consumer=b.consumer()
    batches=list(b.qualification_batches(q,apps))
    cp=cfg['proposed_caps']
    prior=lambda p:sum(x.stat().st_size for x in p.rglob('*') if x.is_file())
    counter=0
    for af in (apps[:1],apps[1:]):
        old=batches[counter:counter+len(af)]
        ref,census=write_year(root,af,old,consumer,rows,origin='ARTIFICIAL',expected_axis=21052,
                              approval={'test':True},caps=cp,rss=d.rss,prior_output=prior(root))
        index_path=root/af[0]['observation_session'][:4]/'index.json'
        idx=json.loads(index_path.read_bytes())
        with np.load(index_path.with_name('roster.npz'),allow_pickle=False) as z:
            for i,(_, (arr,details)) in enumerate(old):
                for k in ('state','reason','life_line','exchange_line','sic_line','transition_packbits','venue_flags','venue_basis'):
                    check(f'exact_{af[i]["observation_session"]}_{k}',np.array_equal(z[k][i],arr[k][0]))
                assert idx['reason_codes_by_decision_date'][arr['date'][0]]==details['reason_codes']
        check('published_only_after_exact_full_readback_'+index_path.parent.name,
              sum(census.values())==len(af)*21052 and 'UNKNOWN' in census and Path(ref['path']).exists())
        counter+=len(af)
    check('cross_year_observation_key_stays_2019',json.loads((root/'2019/COMMIT.json').read_bytes())['last_decision']=='2020-01-02')
    year=apps[1:]
    def attempt(folder,af,items,caps=cp):
        folder.mkdir(exist_ok=True)
        return write_year(folder,af,items,consumer,rows,origin='ARTIFICIAL',expected_axis=21052,
                   approval={'test':True},caps=caps,rss=d.rss,prior_output=0)
    wrong=year[0]|{'score_at':year[0]['qualification_asof_at']}
    reject('score_eq_qual_rejected',lambda:attempt(root/'bad_clock',[wrong],[]),'EXACT_NEXT_CLOSE_AND_SCORE_CLOCK')
    ap,(axis,idx)=batches[1]
    bad=axis|{'state':axis['state'].copy()}
    old=int(bad['state'][0,0])
    bad['state'][0,0]=3
    kv={v:k for k,v in idx['state_codes'].items()}
    e=idx['dates'][0]
    wrong_counts=e['counts'].copy()
    wrong_counts[kv[old]]-=1
    wrong_counts['X']=1
    reject('review_unknown_state_enum_despite_matching_census',
           lambda:attempt(root/'bad_state',[ap],[(ap,(bad,idx|{'dates':[e|{'counts':wrong_counts}]}))]),
           'EXACT_THREE_STATE_COUNTS')
    reject('oversize_year_detected_before_allocation',
           lambda:attempt(root/'small_array',[ap],[batches[1]],cp|{'year_arrays_bytes':1}),'YEAR_UNCOMPRESSED_ARRAY_CAP')
    reject('wrong_batch_date_rejected',lambda:attempt(root/'bad_day',[ap],[batches[2]]),'EXACT_RENDERED_APPOINTMENT')
    reject('interrupted_before_commit_retained',
           lambda:attempt(root/'small_output',[ap],[batches[1]],cp|{'year_output_bytes':1}),'YEAR_ENCODED_AND_CUMULATIVE_CAP')
    check('failed_output_has_pending_no_commit',
          (root/'small_output/2020/roster.npz.pending').exists() and not (root/'small_output/2020/COMMIT.json').exists())
    reject('failed_folder_cannot_be_silently_resumed',
           lambda:attempt(root/'small_output',[ap],[batches[1]]),'File exists')
with (r.HERE/'public_result.json').open('x') as out:
    json.dump(dict(pid=os.getpid(),checks=checks,exit_expected=0,actual_qualification_body_reads=0,price_calls=0,
        artificial_positions=63156,peak_rss=d.rss(),effects=False),out,indent=2)
    out.write('\n')
print(f'C136_PUBLIC_TEST pid={os.getpid()} checks={len(checks)} artificial_positions=63156',flush=True)
