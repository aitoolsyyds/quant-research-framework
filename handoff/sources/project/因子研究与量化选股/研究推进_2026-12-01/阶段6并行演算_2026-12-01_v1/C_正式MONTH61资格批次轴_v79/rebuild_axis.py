"""Independent metadata-only MONTH61 axis and streaming canonical key hashes."""
from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import os
import resource
import sys
import time
import traceback
from zoneinfo import ZoneInfo

import numpy as np

H=Path(__file__).resolve().parent
N=H.parent
A66=N/'A_正式月度61网格与列式原型_v66'
A67=N/'A_正式月度61精确预热物理计划_v67'
C75=N/'C_A67_A68月度61校准独验准备_v75'
A70=N/'A_月度61真实校准_v70'
RUN70=N/'A_MONTH61共享计算与恢复_v69/real_calibration_v70'
PINS={A66:('ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28','files'),
      A67:('96323369a13623775e2987fdd5d26268bbbdbd98a1c463ee12554e072c2dcf92','members'),
      C75:('8ad0676bb8c03afcf3a86c2de488ad3c3810bf1601e84191bc96c7574fef4d40','members'),
      A70:('fbe5f51feb5e3ef27d2eaf78e91d497133f82e55ff13aed55cad307f8c0bcd95','files')}
YEARS=tuple(range(2010,2026))
MONTHS=tuple(f'{y}{m:02}' for y in YEARS for m in range(1,13))
OVERLAY=(641563,641950)
NZ=ZoneInfo('America/New_York')
GIB=1<<30
READS=[]
PROFILE='MONTH61_FORMAL_CONDITIONAL_NY_QUAL_MODEL_CLOSE_PLUS_ONE_V1_PROPOSAL'
FLOOR='1997-12-31'
SOURCE_COUNT=61


def wire(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def digest(b):
    return sha256(b).hexdigest()


def saved(name,obj):
    p=H/name
    raw=wire(obj)+b'\n'
    assert len(raw)+sum(x.stat().st_size for x in H.rglob('*') if x.is_file())<16<<20
    with p.open('xb') as f:f.write(raw)
    return dict(path=str(p),sha256=digest(raw),bytes=len(raw))


def rmeta(p,pin):
    p=Path(p)
    assert not any(x['path']==str(p) for x in READS)
    st=p.stat()
    assert st.st_size+sum(x['bytes'] for x in READS)<=32<<20
    b=p.read_bytes()
    h=digest(b)
    assert isinstance(pin,str) and pin==h or isinstance(pin,dict) and pin['sha256']==h and pin['bytes']==len(b)
    assert p.stat().st_mtime_ns==st.st_mtime_ns and len(b)==st.st_size
    READS.append(dict(path=str(p),sha256=h,bytes=len(b),classification='frozen_axis_or_run_control'))
    return b


class Inputs:
    def __init__(self):
        self.manifest={}
        for root,(h,member_key) in PINS.items():
            doc=json.loads(rmeta(root/'delivery_manifest.json',h))
            records=doc[member_key]
            self.manifest[root]={r['relative_path']:r for r in records}
            assert len(self.manifest[root])==len(records)

    def buffer(self,root,name):
        if root is A70:
            # A70 manifest includes controls under two different external roots.
            assert name in ('baseline_receipt.json','prefix_receipt.json','resume_receipt.json','resume_vs_uninterrupted.json')
            path=(A70 if name=='resume_vs_uninterrupted.json' else RUN70)/name
            k=str(path.relative_to(N))
        else:
            assert name in {'eligibility_axes.npz','qualification_grid.json','production_batch_plan.json',
                            'full_shared_warmup_readset.json','native_last_warmup_date.jsonl','exact_quote_readset.json',
                            'qualification_scoring_clock_profile.json','calibration_scope_and_execution.json',
                            'overlay_deferred_input_scope.json','expected_scope.json','expected_keys.json'}
            path=root/name;k=name
        return rmeta(path,self.manifest[root][k])

    def json(self,root,name):
        return json.loads(self.buffer(root,name))


def parse_axis(raw):
    with np.load(BytesIO(raw),allow_pickle=False) as x:
        ids=x['ids'].tolist()
        assert len(ids)==21052 and ids==sorted(set(ids))
        assert x['ids'].dtype==np.int64 and x['periods'].tolist()==list(MONTHS)
        names=('next_session_eligible','next_session_unknown','next_session_paired','next_session_transition')
        unpack={}
        for name in names:
            a=x[name]
            assert a.dtype==np.uint8 and a.shape==(192,(len(ids)+7)//8)
            bits=np.unpackbits(a,axis=1,bitorder='little')
            assert not bits[:,len(ids):].any()
            unpack[name.removeprefix('next_session_')]=[
                {ids[i] for i in np.flatnonzero(row[:len(ids)])} for row in bits]
    return tuple(ids),unpack


class Hasher:
    """Write the exact canonical sorted array virtually, one security-month at a time."""
    def __init__(self,sources):
        assert list(sources)==sorted(set(sources))
        self.tails=tuple(b','+wire(s)+b',"raw"]' for s in sources)
        self.hash=sha256(b'[')
        self.n=0
        self.last=None

    def pair(self,p,n):
        if self.last is not None and (p,n)<=self.last:raise ValueError('PAIR_REPEATED_OR_MISORDERED')
        stem=b'['+wire(p)+b','+str(n).encode('ascii')
        chunk=b','.join(stem+end for end in self.tails)
        if self.n:self.hash.update(b',')
        self.hash.update(chunk)
        self.n+=len(self.tails)
        self.last=p,n

    def finish(self):
        h=self.hash.copy()
        h.update(b']')
        return dict(keys=self.n,canonical_key_sha256=h.hexdigest())


def stamp(s):
    x=datetime.fromisoformat(s)
    assert x.utcoffset() is not None
    return x.astimezone(timezone.utc)


def month_clock(idx,g,c):
    a=stamp(g['B53_like_score_at'])
    s=stamp(c['proposed_minimum_score_clock'])
    e=c['observation_endpoint']
    y,m=int(idx[:4]),int(idx[4:])
    assert e[:7]==f'{y}-{m:02}' and int(e[-2:])<=monthrange(y,m)[1]
    assert c['period_id']==g['period']==idx and g['month_end_observation']==e
    assert s==a+timedelta(seconds=1)==stamp(g['stored_delayed_key_clock'])==stamp(c['original_qualification_model_clock'])
    assert a.isoformat()==stamp(c['B53_score_close_candidate']).isoformat() and actual_unknown(c)
    assert date.fromisoformat(e)<s.astimezone(NZ).date()
    assert s.astimezone(NZ).date().isoformat()==g['next_session_decision_date']==c['qualification_effective_date_NY']
    return dict(observation_endpoint=e,score_at=s.isoformat(),baseline_B53_at=a.isoformat(),
                qualification_model_at=s.isoformat(),actual_qualification_published_at=None,
                effective_date_ny=c['qualification_effective_date_NY'])


def actual_unknown(c):
    return c['actual_qualification_published_at'] is None and c['strict_known_at_proven'] is False


def source_band(native):
    return 'B5_ORDINARY_OVERLAY' if native in OVERLAY else 'TYPED_BASE'


def classified(eligible,unknown,paired,transition):
    assert not eligible&unknown
    return dict(candidate_security_months=None,eligible=len(eligible),unknown=len(unknown),
                paired_conditional=len(eligible&paired),assumption_based_conditional=len(eligible-paired),
                transition_uncertain_among_eligible=len(eligible&transition),
                typed_base_eligible=sum(source_band(x)=='TYPED_BASE' for x in eligible),
                overlay_eligible=sum(source_band(x)=='B5_ORDINARY_OVERLAY' for x in eligible),
                strict_known_at=0)


def reconstruct(inputs):
    grid=inputs.json(A66,'qualification_grid.json')
    plan=inputs.json(A66,'production_batch_plan.json')
    warm=inputs.json(A66,'full_shared_warmup_readset.json')
    scopes=inputs.json(A67,'calibration_scope_and_execution.json')
    profile=inputs.json(A67,'qualification_scoring_clock_profile.json')
    phy=inputs.json(A67,'exact_quote_readset.json')
    overlay=inputs.json(A67,'overlay_deferred_input_scope.json')
    cw=inputs.json(C75,'expected_scope.json')
    ckeys=inputs.json(C75,'expected_keys.json')
    old=inputs.json(A70,'resume_vs_uninterrupted.json')
    ids,bits=parse_axis(inputs.buffer(A66,'eligibility_axes.npz'))
    older_caps={r['native_id']:r['last_requested_session']
          for r in map(json.loads,inputs.buffer(A66,'native_last_warmup_date.jsonl').splitlines())}
    source_ids=tuple(sorted(warm['first61_sources']))
    assert len(source_ids)==len(set(source_ids))==SOURCE_COUNT
    assert set(source_ids)==set(scopes['expected_counts']['source_ids'])==set(cw['source_ids'])
    assert warm['input_start']==phy['planned_input_range'][0]==FLOOR and warm['input_end']==phy['planned_input_range'][1]=='2025-12-31'
    assert profile['profile_version']==PROFILE and not grid['strict_PIT']
    assert grid['actual_source_publication'] is None and not grid['eligibility_conditioned_on_prices_or_labels']
    assert len(phy['physical_parts'])==64 and phy['body_bytes_here']==0
    all_natives_by_bucket={i:{n for n in ids if n%64==i} for i in range(64)}
    physical={p['source']['bucket']:p for p in phy['physical_parts']}
    assert set(physical)==set(range(64))

    clocks={}
    parts={}
    for y in YEARS:
        for b in range(64):
            parts[b,y]=dict(hasher=Hasher(source_ids),natives=set(),classes=Counter(),months={})
    summary_by_month={}
    bounds=defaultdict(list)
    all_keys=Hasher(source_ids)
    overlap_keys=Hasher(source_ids)
    controller_pairs={(p,n) for p,n,_,_ in ckeys}
    matched_pairs=set()
    first_scope={}
    for p,ng,g,i in zip(MONTHS,grid['periods'],profile['periods'],range(192),strict=True):
        clk=month_clock(p,ng,g);clocks[p]=clk
        assert all(clk[name]==cw['clocks'][p][k] for name,k in (
            ('observation_endpoint','observation_end'),('score_at','score_at'),('qualification_model_at','qualification_at')))
        e,u,paired,trans=(bits[k][i] for k in ('eligible','unknown','paired','transition'))
        c=classified(e,u,paired,trans)
        c['candidate_security_months']=len(ids)
        c['known_not_eligible']=len(ids)-len(e)-len(u)
        actual=ng['next_session']
        assert [actual[k] for k in ('eligible','unknown','cond_paired_history_eligible','cond_no_paired_history_eligible',
                                 'transition_uncertain_eligible')]==[c[k] for k in ('eligible','unknown','paired_conditional',
                                 'assumption_based_conditional','transition_uncertain_among_eligible')]
        assert g['eligible_security_months']==len(e)
        assert ng['expected_keys']==dict(MONTH56=len(e)*56,REFERENCE5=len(e)*5,first61=len(e)*61)
        summary_by_month[p]=c
        year=int(p[:4])
        for n in sorted(e):
            b=n%64
            all_keys.pair(p,n)
            parts[b,year]['hasher'].pair(p,n)
            bounds[n].append(p)
            if (p,n) in controller_pairs:overlap_keys.pair(p,n);matched_pairs.add((p,n))
        for b,universe in all_natives_by_bucket.items():
            group=e&universe
            unknown=u&universe
            cc=classified(group,unknown,paired,trans)
            cc['candidate_security_months']=len(universe)
            cc['known_not_eligible']=len(universe)-len(group)-len(unknown)
            part=parts[b,year]
            part['natives'].update(group)
            part['classes'].update(cc)
            part['months'][p]=cc
            if year==2010 and b==8:first_scope[p]=sorted(group)

    declared={(r['bucket'],int(r['year'])):r for r in plan['partitions']['shards']}
    assert len(parts)==len(declared)==plan['partitions']['count']==1024
    summaries=[]
    for (bucket,y),p in sorted(parts.items()):
        h=p['hasher'].finish(); n=p['classes']['eligible']
        row=dict(bucket=bucket,year=str(y),eligible_security_months=n,unique_native_this_year=len(p['natives']),
                 month56_rows=n*56,reference5_rows=n*5,output_rows=n*61)
        assert row==declared[bucket,y] and h['keys']==n*SOURCE_COUNT and len(p['months'])==12
        summaries.append(dict(row,canonical_key_sha256=h['canonical_key_sha256'],
            qualification_classes=dict(p['classes']),months=p['months']))
    totals=Counter()
    for x in summaries:totals.update(x['qualification_classes'])
    assert totals['eligible']==489677 and len(bounds)==6075 and sum(x['output_rows'] for x in summaries)==29870297
    assert (totals['paired_conditional'],totals['assumption_based_conditional'],totals['unknown'])==(159545,330132,68304)
    assert totals['transition_uncertain_among_eligible']==1019 and totals['strict_known_at']==0
    assert totals['candidate_security_months']==4041984 and totals['overlay_eligible']==38
    assert totals['eligible']+totals['known_not_eligible']+totals['unknown']==totals['candidate_security_months']
    assert all_keys.finish()['keys']==29870297 and len(older_caps)==len(bounds)
    assert {str(y):sum(x['output_rows'] for x in summaries if x['year']==str(y))for y in YEARS}==plan['partitions']['exact_first61_by_year']

    assert matched_pairs==controller_pairs and len(ckeys)==len(controller_pairs)*61==16287
    assert overlap_keys.finish()==dict(keys=16287,canonical_key_sha256=scopes['expected_key_sha256'])
    assert digest(wire(ckeys))==overlap_keys.finish()['canonical_key_sha256']==cw['key_hashes']['all']
    assert old['expected_keys']==16287 and old['effects']==0
    expected_overlap=sorted([p,n,s,'raw'] for p,n in controller_pairs for s in source_ids)
    assert ckeys==expected_overlap
    # Special-security qualification axes are unchanged and carrier identities are disjoint from base.
    ext={r['permaticker']:r for r in overlay['historical_separation_mapping']}
    assert set(ext)==set(OVERLAY) and ext[641563]['excluded_unit_native_id'] not in OVERLAY and ext[641950]['excluded_unit_native_id'] not in OVERLAY
    assert [len(bounds[n]) for n in OVERLAY]==[20,18]
    assert all(cw['overlay_periods'][str(n)]==bounds[n] for n in OVERLAY)
    native_records={}
    for n,pp in sorted(bounds.items()):
        a,z=pp[0],pp[-1]
        p=physical[n%64]
        last=clocks[z]['observation_endpoint']
        assert last==older_caps[n]==p['source_day_max_by_native'][str(n)] and n in p['selected_native_ids']
        start=ext[n]['ordinary_observation_start'] if n in OVERLAY else FLOOR
        assert start<=clocks[a]['observation_endpoint']
        native_records[str(n)]=dict(bucket=n%64,carrier_namespace=source_band(n),read_floor=start,
            first_qualified_period=a,last_qualified_period=z,eligible_security_months=len(pp),
            first_observation_endpoint=clocks[a]['observation_endpoint'],last_observation_endpoint=last,
            first_score_at=clocks[a]['score_at'],last_score_at=clocks[z]['score_at'])
    for b,p in physical.items():
        assert set(p['selected_native_ids'])=={n for n in bounds if n%64==b}
    first=prepare_first(first_scope,summaries,physical[8],clocks,source_ids,cw,overlap_keys.finish())
    resources=resource_scenarios(inputs,plan,phy,old,first,all_keys.finish()['keys'])
    return dict(totals=dict(totals),all_keys=all_keys.finish(),batch_count=len(summaries),
        scope=saved('axis_recipe.json',dict(version='C79_MONTH61_INDEPENDENT_KEY_AXIS_V1',
              eligibility_bits='A66 ASCII YYYYMM periods, positive int64 IDs, uint8 next_session eligible packed little endian',
              month_clock_profile=PROFILE,actual_qualification_published_at=None,paired_source_claim_is_conditional=True,
              keys_scope='for each eligible (period, native) emit all sorted 61 IDs with raw; no price/label input and no eligibility from current membership',
              batch_key='(native_id MOD 64, int(period[0:4]))', key_order='period lex, native numeric, source Unicode, component raw',
              hash_semantics='SHA256 of UTF-8 canonical JSON array, no whitespace or trailing LF; empty []',
              per_batch_no_price=True,source_ids=source_ids,clocks=clocks,monthly_classes=summary_by_month,
              axes_authority=PINS[A66][0],physical_authority=PINS[A67][0],C75_calibrated_overlap=overlap_keys.finish(),
              global_denominator=all_keys.finish(),namespace_notes=overlay['historical_separation_mapping'])),
        batches=saved('batch_summaries_1024.json',summaries),native=saved('native_warmup_bounds_6075.json',native_records),
        first=saved('first_bucket8_2010_scope.json',first),resources=saved('capacity_scenarios.json',resources))


def prepare_first(by_month,summaries,route,clocks,sources,cw,overlap):
    first=next(x for x in summaries if (x['bucket'],x['year'])==(8,'2010'))
    assert len(by_month)==12 and sum(map(len,by_month.values()))==first['eligible_security_months']
    ids=set().union(*(set(ns) for ns in by_month.values()))
    spans=[]
    lo=FLOOR;hi=clocks['201012']['observation_endpoint']
    for rg in route['row_groups']:
        if rg['date_min']<=hi and rg['date_max']>=lo and (
             rg['native_min'] is None or any(rg['native_min']<=n<=rg['native_max'] for n in ids)):
            spans.append((rg['row_group'],rg['compressed_bytes'],rg['rows']))
    cal=set(cw['dense_periods']['201001'])
    assert cal==set(by_month['201001'])
    assert len(ids)==first['unique_native_this_year'] and '201012' in by_month
    return dict(batch=first,first_scope='FULL_2010_BUCKET_08_12_COMPLETE_MONTHLY_ELIGIBLE_POOLS',
                native_by_month=by_month,score_at_by_month={p:clocks[p]['score_at'] for p in by_month},
                membership_is_not_2020_or_current_sample=True,observation_cap_by_native={
                  str(n):max(clocks[p]['observation_endpoint'] for p,ns in by_month.items() if n in ns) for n in sorted(ids)},
                known_A70_intersection=dict(period='201001',native_count=len(cal),keys=len(cal)*61,
                    whole_calibration_keys=overlap['keys']),
                reuse=dict(strategy='single shared bucket history per production identity; one source projection, preserve per-native state and year commits',
                    candidate_bucket_only_2010_preflight=dict(start=lo,end=hi,metadata_only_groups=spans,
                       selected_compressed_bytes=sum(b for _,b,_ in spans),selected_physical_rows=sum(r for _,_,r in spans),
                       projected_columns_count=len(route['schema'])),
                    all_year_approved_plan_bytes=route['total_compressed_bytes'],
                    full_run_reuses_2010_verified_buffer_if_authorized_and_identical=True,
                    raw_body_read_here=0,authorization_here=False),
                checkpoints=dict(segments=['2010-01..2010-06','2010-07..2010-12'],
                    compare_same_owned_cache_baseline=True,stress=['pre-first cell','exact month-end NULL','next clock +1s',
                      'known missing vs unknown','future append','zero and invalid volume','June to July carry','year boundary 2010-12 to 2011-01'],
                    persistence='Within-year work can be separately recoverable. Publish bucket/year only once its full twelve-month key set matches.',
                    year_carry='persist native keyed month closing evidence, calendar gaps, repair anchor, exact rolling window states, input reference IDs, code/profile/role versions; do not recalculate from a truncated year or apply a month-later anchor to the prior month.'),
                numeric_qa=dict(all_keys=['period/native/source/component','source and project version','parameters','state and raw type',
                  'exact units and clocks','canonical complete ordered leaves roundtrip','missing/duplicate keys','resume equality'],
                  reference='C76 frozen independent numerical oracles and C78 scope; no production dispatcher as expected',
                  sample_plan='Before results choose lowest two native IDs in each month and one additional deterministic transitioning eligible ID where there is one. Compute all 61 scoped keys for selected native-months with C76 and further hand-check High52, Price/prc, return lags, VolumeTrend and public-reference roles. Explicitly count finite/null/held and sampled/all denominator. Reuse A70 exact 201001 keys as a separate regression only.'),
                first_year_only_open_scope_is_not_approval=True)


def resource_scenarios(inp,plan,physical,payload,first,keys):
    r={s:inp.json(A70,s+'_receipt.json') for s in ('prefix','resume','baseline')}
    assert len({x['run_id'] for x in r.values()})==1
    assert r['baseline']['combined_scope_keys']==16287 and r['baseline']['formula_contexts']==90
    assert r['resume']['combined_scope_keys']==16287 and r['prefix']['combined_scope_keys']==5856
    per_lane=payload['compressed_bytes_consumed']//2
    assert per_lane*2==173277628
    scenarios=[]
    def scenario(mode,bytes_obs,n):
        return dict(mode=mode,observed_bytes=bytes_obs,observed_keys=n,
             bytes_per_key=float(Fraction(bytes_obs,n)),full_geometry_bytes=round(Fraction(bytes_obs*keys,n)),
             first_bucket_year_geometry_bytes=round(Fraction(bytes_obs*first['batch']['output_rows'],n)),status='UNMEASURED_LINEAR_STORAGE_SCENARIO')
    scenarios.append(scenario('A70_canonical_gzip_one_lane',per_lane,16287))
    scenarios.append(scenario('A66_V4_single_namespace_small_fixture',plan['codec_resource_model']['sample_sorted_parts_bytes'],987))
    for presumed in (256,384,512):
        scenarios.append(scenario(f'A71_unmeasured_hypothesis_{presumed}_bytes_per_key',presumed,1))
    usage=os.statvfs(H)
    free=usage.f_bavail*usage.f_frsize
    reserve=8*GIB
    scratch=3*GIB
    room=max(0,free-reserve-scratch)
    base=r['baseline']['elapsed_seconds']
    return dict(scenario_not_measurement=True,A70_actual_runs={s:dict(seconds=x['elapsed_seconds'],keys=x['combined_scope_keys'],
        formula_contexts=x['formula_contexts'],rss=x['peak_rss_bytes'],known_run_id=x['run_id']) for s,x in r.items()},
        output_records=keys,output_geometries=scenarios,
        full_year_schema_proven_scaling=False,
        A71_status='candidate work; no codec output body read and no adopted performance measurement',
        host_disk_probe_bytes=free,reserve_bytes=reserve,illustrative_scratch_margin_bytes=scratch,
        illustrative_persistent_room_bytes=room,illustrative_persistent_bytes_per_key_max=room/keys,
        one_source_pass_metadata_bytes=physical['totals']['compressed_bytes'] if 'compressed_bytes' in physical['totals']
            else sum(p['total_compressed_bytes'] for p in physical['physical_parts']),
        CPU_scenarios=dict(A70_baseline_elapsed_proxy_seconds=base,
            key_linear_serial_elapsed_proxy_seconds=base*keys/16287,
            native_context_linear_serial_elapsed_proxy_seconds=base*6075/90,
            limits='Wall-time proxies from one accepted calibration, not CPU seconds or actual full-scope throughput. Native model ignores longer per-native series; per-key model ignores reusable history/state; neither measures RSS/I/O/codec saturation at a full bucket. Re-estimate only after A71 real codec/full twelve-month first-bucket measurement with state continuity and no result/effect calculation.'),
        reuse_note='Scan each of 64 typed buckets once to the accepted native cutoff, retain bounded reusable per-native history/state, advance across years, and commit year data idempotently. Overlay read once in its own namespace. No per-factor copy, no repeated year-scans.')


def selftest():
    fixture=[('201912',2),('201912',10),('202001',2)]
    src=['A','Z中文']
    for group in ([],fixture[:2],fixture[2:],fixture):
        h=Hasher(src)
        for p,n in group:h.pair(p,n)
        expected=[[p,n,s,'raw'] for p,n in group for s in src]
        assert h.finish()==dict(keys=len(expected),canonical_key_sha256=digest(wire(expected)))
    h=Hasher(src);h.pair('201912',2)
    try:h.pair('201912',2)
    except ValueError:pass
    else:raise AssertionError('duplicate not rejected')
    try:classified({1,2},{2},{1},{2})
    except AssertionError:pass
    else:raise AssertionError('unknown overlap not rejected')
    c=classified({1,2},{3},{1},{1,2,3})
    assert c['paired_conditional']==c['assumption_based_conditional']==1 and c['transition_uncertain_among_eligible']==2 and c['unknown']==1
    assert source_band(641563)!=source_band(641785) and source_band(641950)!=source_band(642062)
    return 8


if __name__=='__main__':
    start=time.monotonic()
    rc=2;r={}
    print(f'START C79 pid={os.getpid()}',flush=True)
    try:
        tests=selftest()
        r=reconstruct(Inputs())
        r['artificial']=tests
        rc=0
    except Exception:
        r['failure']=traceback.format_exc()
        print(r['failure'],flush=True)
    finally:
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
        if rss>GIB:rc=2
        r.update(pid=os.getpid(),seconds=time.monotonic()-start,exit_code=rc,
            rss_bytes=rss,controls=READS,control_bytes=sum(x['bytes'] for x in READS),
            max_threads=2,source_payload_reads=0,factor_value_payload_reads=0,formula_runs=0,effect_runs=0)
        saved('run_receipt.json',r)
        print(f'END C79 pid={os.getpid()} exit={rc} batches={r.get("batch_count")} keys={r.get("all_keys",{}).get("keys")}',flush=True)
    sys.exit(rc)
