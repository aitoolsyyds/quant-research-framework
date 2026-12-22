"""Metadata, qualification census and file STAT only. No factor/parquet bodies."""
from collections import Counter
from datetime import datetime,timezone
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
A66=B/'A_正式月度61网格与列式原型_v66'
D89=B/'D_财报162正式计算扩展排程_v89'
C100=B/'C_递归77双路读取入口修复_v100'
A99=B/'A_MONTH61首波35与44实际核算_v99'
RESERVE=8<<30
SOURCES={
    'A_ARY_ONLY':('D_财报28完整月池实际演算_v95',28),
    'B_OSAP_MIXED_QUARTER':('D_财报8年季混合内存预算恢复_v98',8),
    'C_JKP_BALANCE_AND_GROWTH':('D_财报47完整月池实际演算_v101',47),
    'D_JKP_STRICT4Q_FLOW':('D_财报75完整月池实际演算_v103',75),
    'E_JKP_STRICT4Q_STATISTICS':('D_财报4统计完整月池实际演算_v105',4),
}


def read_control(p):
    raw=p.read_bytes()
    return json.loads(raw),dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def write(name,d):
    with (H/name).open('x') as f:
        json.dump(d,f,ensure_ascii=False,indent=2)
        f.write('\n')


def read_sample(run):
    root=B/run
    summary,sp=read_control(root/'readback.json')
    ready,rp=read_control(root/'RESULT_READY.json')
    launch,_=read_control(root/'launch_receipt.json')
    wires,_=read_control(root/'linked_outputs.json')
    assert summary['keys']==ready.get('keys',ready.get('actual_keys')) and len(wires)==131
    paths={str(Path(x['path']).resolve()):x for x in wires.values()}
    assert len(paths)==len(wires) and all(Path(k).stat().st_size==d['bytes'] for k,d in paths.items())
    bytes_read=sum(Path(p).stat().st_size for p in paths)
    payloads={p:x for p,x in paths.items() if p.endswith('.jsonl.gz')}
    assert len(payloads)==64 and bytes_read==summary['output_bytes']
    bucket_bytes=sum(x['bytes'] for x in payloads.values())
    return dict(sample_202012_keys=summary['keys'],natives=2590,stat_total_bytes=bytes_read,
       stat_bucket_payload_bytes=bucket_bytes,linked_files=len(wires),launch_native_pid=launch['pid'],
       readback=sp,result_ready=rp,
       wall_seconds=next(summary[k] for k in ('producer_wall_seconds','wall_seconds','producer_elapsed_seconds') if k in summary))


def monthly_wave():
    d,p=read_control(A99/'production_result.json')
    coords={}
    files={}
    commit_keys=0
    for batch in d['batches']:
        for x in batch['commits']:
            cp=x['commit']
            c,verified=read_control(Path(cp['path']))
            assert verified==cp and c['complete_wire_match'] and c['keys']==x['keys']
            commit_keys+=c['keys']
            for collection,dst in ((c['files'].values(),files),(c['coordinate_pins'],coords)):
                for f in collection:
                    if f['path'] in dst:
                        assert dst[f['path']]==f['bytes']
                    dst[f['path']]=f['bytes']
    assert d['total_committed_keys']==commit_keys
    union=files|coords
    assert all(Path(f).stat().st_size==s for f,s in union.items())
    return dict(control=p,scope='A99 buckets 35 & 44, 2010–2025; observed production density only',
      keys=commit_keys,data_files=len(files),coordinate_files=len(coords),
      stat_data_bytes=sum(files.values()),stat_coordinate_bytes=sum(coords.values()),
      stat_unique_referenced_bytes=sum(union.values()))


def recursive_wave():
    probe=C100/'current_progress.json'
    meta,p=read_control(probe)
    seen=set()
    bytes_by_kind=Counter()
    files=0
    for root,dirs,names in os.walk(C100/'buckets',followlinks=False):
        for name in names:
            f=Path(root)/name
            if f.is_symlink():
                continue
            try:z=f.stat()
            except FileNotFoundError:continue
            key=z.st_dev,z.st_ino
            if key in seen:continue
            seen.add(key)
            files+=1
            if 'pending' in name:
                kind='in_flight'
            elif name.endswith('.jsonl.gz') and name.removesuffix('.jsonl.gz').isdigit():
                kind='native_encoded_output'
            elif name.endswith(('.parquet','.npy','.npz','.gz')):
                kind='other_payload'
            else:
                kind='metadata_or_logs'
            bytes_by_kind[kind]+=z.st_size
    after=read_control(probe)[1]
    expected=sum(a['keys_expected'] for a in meta['buckets'])
    observed=meta['observed']['keys']
    return dict(before=p,after=after,scope='active C100 resumed 63-bucket 2020-12-31 lane only',
       control_stable=(after==p),files=files,stat_bytes_by_kind=dict(bytes_by_kind),
       stat_bytes_total=sum(bytes_by_kind.values()),observed_keys=observed,
       in_scope_keys=expected,reported_complete_buckets=meta['state'].get('COMPLETE_MATCH',0),
       planned_remaining_keys=expected-observed,
       addl_run_bytes_linear=round(Fraction(sum(bytes_by_kind.values()),observed)*(expected-observed)) if observed else None)


def calendar_rows():
    q,qp=read_control(A66/'qualification_grid.json')
    ns=q['counts']['next_session']
    assert len(q['periods'])==192 and q['actual_source_publication'] is None and q['strict_PIT'] is False
    rows=[]
    for g in q['periods']:
        score=datetime.fromisoformat(g['stored_delayed_key_clock'])
        assert score.tzinfo and score.microsecond==0 and score.second==1 and score.date().isoformat()==g['next_session_decision_date']
        n=g['next_session']['eligible']
        rows.append(dict(period=g['period'],decision_at=g['stored_delayed_key_clock'],
            source_observation_day=g['month_end_observation'],next_session_date=g['next_session_decision_date'],
            eligible_natives=n,unknown_outside_required_axis=g['next_session']['unknown'],
            included_transition_uncertain=g['next_session']['transition_uncertain_eligible'],
            keys_by_group={s:n*c for s,(_,c) in SOURCES.items()},total_keys=n*162))
    assert [x['period'] for x in rows]==[f'{y}{m:02}' for y in range(2010,2026) for m in range(1,13)]
    assert sum(x['eligible_natives'] for x in rows)==ns['eligible_security_months']==489677
    assert next(r for r in rows if r['period']=='202012')['eligible_natives']==2590
    v=read_control(D89/'fiscal162_sources.json')
    qgroups={k:[] for k in SOURCES}
    for c in v[0]['all_162_individual_rows']:
        qgroups[c['group']].append(c['source_id'])
    assert len({s for j in qgroups.values() for s in j})==162
    assert [len(x) for x in qgroups.values()]==[c for _,c in SOURCES.values()]
    grouped=[]
    for yr in range(2010,2026):
        m=[x for x in rows if x['period'][:4]==str(yr)]
        grouped.append(dict(year=yr,months=[x['period'] for x in m],keys=sum(x['total_keys'] for x in m),
            security_months=sum(x['eligible_natives'] for x in m),
            unknown_memberships=sum(x['unknown_outside_required_axis'] for x in m), keys_by_group={
                x:sum(p['keys_by_group'][x] for p in m) for x in SOURCES}))
    return rows,grouped,qgroups,qp,v[1],ns


def main():
    began=datetime.now(timezone.utc).isoformat()
    months,years,source_groups,a66,d89,ns=calendar_rows()
    native_months=sum(r['eligible_natives'] for r in months)
    total_keys=native_months*162
    base={}
    for group,(folder,c) in SOURCES.items():
        x=read_sample(folder)
        assert x['sample_202012_keys']==2590*c
        x.update(target_full_study_keys=native_months*c,
                 representative_encoded_bytes_per_key=x['stat_total_bytes']/x['sample_202012_keys'],
                 full_linear_bytes=round(Fraction(x['stat_total_bytes'],2590)*native_months),
                 additional_if_all_202012_accepted_and_reused=round(Fraction(x['stat_total_bytes'],2590)*(native_months-2590)))
        base[group]=x
    row_pins=[]
    for folder in ('正式样本计算范围_v1.json','正式样本计算共用规则_v1.json','当前正式样本计算批次.json'):
        obj,desc=read_control(CTL/folder)
        row_pins.append(desc)
    study,_=read_control(CTL/'当前正式样本计算批次.json')
    month61=monthly_wave()
    c100=recursive_wave()
    stats=os.statvfs(H)
    free=stats.f_bavail*stats.f_frsize
    month61_remaining=study['monthly_production_scope']['keys']-study['MONTH61_current_root_accepted']['keys']
    month61['remaining_accepted_scope_keys_not_yet_accepted']=month61_remaining
    month61['projected_remaining_data_bytes_upper_if_all_unaccepted_are_new']=round(
        Fraction(month61['stat_unique_referenced_bytes'],month61['keys'])*month61_remaining)
    now_fiscal=sum(x['stat_total_bytes'] for x in base.values())
    extrapolated=sum(x['full_linear_bytes'] for x in base.values())
    future_fiscal=sum(x['additional_if_all_202012_accepted_and_reused'] for x in base.values())
    temp=2<<30
    allowance=free-RESERVE-month61['projected_remaining_data_bytes_upper_if_all_unaccepted_are_new']-c100['addl_run_bytes_linear']-temp
    needed_per_key=max(0,allowance)/(total_keys-2590*162)
    write('monthly_schedule.json',dict(status='D104_PLANNED_ONLY',source_groups=source_groups,source_ledger=d89,
       scope_pins=row_pins,qualification_census=a66,security_months=native_months,keys=total_keys,
       next_session_census_summary=ns,months=months,years=years,month_count=len(months),
       output_partition='decision month, source lane, native %64; one owner per exact key',
       accepted_dimension='conditional next-session eligibility, actual publication remains NULL',
       prewarm_by_lane={
        'A_ARY_ONLY':'maximum exact source endpoint lag plus ARY maturity/carry; keep full prepared prefix until per-source joint endpoint bounds independently verified',
        'B_OSAP_MIXED_QUARTER':'last 12 months and max carry; ARY ChTax prior may request t-29; GPlag_q and rd_sale_q retained ffill history with invalid barriers, so no artificial global cutoff',
        'C_JKP_BALANCE_AND_GROWTH':'max 36 calendar lag + up to 18 months maturity = 54 calendar months',
        'D_JKP_STRICT4Q_FLOW':'max lag60 + 9 older quarter months + up to 18 months maturity = 87 calendar months',
        'E_JKP_STRICT4Q_STATISTICS':'87 months for five-year changes; source-count 46 and 37 with exact 16-/8-position single-quarter statistics; no fill from future'},
       earliest_nominal_finite_window_month='200210 for 201001 and the largest fixed 87-month offset; configured ffill may need earlier prefix',
       early_inputs='177-part coverage is physical retention, not historical completeness. For each vintage demonstrate report/month-field/qualification/clock coverage before assuming absence. Preserve required keys as HELD/NULL per source. No 2010 clipping, no legacy score body and no efficacy.'))
    write('storage_stat_and_scenarios.json',dict(status='D104_METADATA_STAT_PLANNING_NOT_CAPACITY_ACCEPTANCE',
       started_at_utc=began,measured_at_utc=datetime.now(timezone.utc).isoformat(),
       source_files=base,no_body_reads=True,observed_period='202012',single_month_keys=2590*162,
       single_month_stat_bytes=now_fiscal,formula_full_keys=total_keys,full_fiscal_json_density_scenario_bytes=extrapolated,
       future_fiscal_if_all_current_month_is_reused=future_fiscal,filesystem_available_bytes=free,
       filesystem_reserved_bytes=RESERVE,filesystem_current_headroom_above_reserve=free-RESERVE,
       MONTH61=month61,C100=c100,temp_allowance_proposal_bytes=temp,
       combined_remaining_inline_scenario_bytes=future_fiscal+month61['projected_remaining_data_bytes_upper_if_all_unaccepted_are_new']+c100['addl_run_bytes_linear'],
       budget_left_for_fiscal_after_competitors_temp_and_reserve_bytes=allowance,
       fiscal_break_even_encoded_bytes_per_remaining_key=needed_per_key,
       all_active_roots_are_already_reflected_in_free_space=True,
       caveat='Density scenarios are not upper bounds. Reuse already-existing files only with matched immutable keys. C100 active stat may not align exactly with its monitor moment. No forecast for expanding its scope beyond the live endpoint lane.'))
    print('D104_METADATA_ONLY',len(months),native_months,total_keys,now_fiscal,extrapolated,free,allowance,flush=True)


if __name__=='__main__':
    main()
