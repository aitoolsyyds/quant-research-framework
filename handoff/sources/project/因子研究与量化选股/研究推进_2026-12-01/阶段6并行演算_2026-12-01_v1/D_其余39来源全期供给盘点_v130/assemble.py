"""Assemble the already frozen source roles, qualification census and reuse evidence."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import shutil

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控'/'新中控接手_2026-12-01'
USED={}


def read(p):
    raw=p.read_bytes()
    USED[str(p)]=dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    return json.loads(raw)


def output(name,o):
    with (H/name).open('x') as f:
        json.dump(o,f,ensure_ascii=False,indent=2)
        f.write('\n')


def main():
    s=read(CTL/'正式样本计算范围_v1.json')
    fixed=read(CTL/'统一REAL已验八类当前产物索引_v1.json')
    snapshot=read(CTL/'当前正式样本计算批次.json')
    d62=B/'D_剩余39真实供给与共享读集_v62'
    d67=B/'D_剩余39共享输入适配_v67'
    roles=read(d62/'run/source_roles_windows.json')
    d67meta=read(d67/'readset_metadata_v1.json')
    d62meta=read(d62/'residual_scope.json')
    both=read(CTL/'D66完整资格名单中控独立限定验收_v1.json')
    market=read(CTL/'D70行情原子与C86真实接入C87独验中控验收_v1.json')
    history=read(CTL/'D82实际供给读账与69节点元数据中控独立验收_v1.json')
    ninety=read(CTL/'D88双版本读账及唯一有限值中控限定验收_v1.json')
    d88=read(B/'D_History2同供给双版本实际核算_v88'/'readback.json')
    beta=read(CTL/'尾部Beta真实接入限定中控验收_v1.json')
    beta_policy=read(CTL/'Beta质量条件原生参考域V2中控采用_v1.json')
    archive=read(CTL/'D73全177财报窄输入三路结构质量中控独立验收_v1.json')
    quotes=read(B/'D_余60桶共享价量实际准备_v78'/'readback.json')
    quote_acceptance=read(CTL/'D78余60桶原生范围与元数据中控独立验收_v1.json')
    read(CTL/'D75共享缓存结构质量与时钟中控独验_v1.json')
    read(CTL/'D77两桶缓存C89独验中控限定验收_v1.json')
    a=read(CTL/'财报162全历史资格轴与首月事前样本中控冻结_v1.json')
    monthly=read(Path(a['schedule']['path']))
    assert USED[a['schedule']['path']]==a['schedule']
    d107=read(CTL/'D107_C108财报列式共享依赖完整无损中控限定验收_v1.json')
    stock_2020=read(CTL/'C136_C137日资格2020完整年度中控限定验收_v1.json')
    other_years=read(CTL/'C136全期日资格其余15年实际准备放行_v1.json')
    c135=read(B/'C_技术265全历史可执行与存储估算_v135'/'capacity_estimates.json')
    root=Path(other_years['out'])
    years={'2020':dict(sessions=stock_2020['observations'],counts=stock_2020['counts'],
                       physical_candidates=stock_2020['candidate_positions'],root_accepted=True)}
    for yr in other_years['years']:
        m=root/yr/'COMMIT.json'
        if not m.exists():
            continue
        obj=read(m)
        assert obj['effects'] is False and obj['price_calls']==0
        assert obj['candidate_positions']==obj['observations']*21052==sum(obj['counts'].values())
        years[yr]=dict(sessions=obj['observations'],counts=obj['counts'],physical_candidates=obj['candidate_positions'],
                      root_accepted=False,observed_local_qualification_commit=USED[str(m)])
    assert len(monthly['months'])==192 and monthly['security_months']==a['security_months']==489677
    group={id:k for k in ['DYNAMIC34','AGEFAM2','HISTORY2','BETA1'] for id in fixed['families'][k]['sources']}
    assert len(group)==39 and {r['source_id'] for r in roles}==set(group)
    assert Counter(r['formal_output_grid'] for r in roles)=={'DAILY':32,'MONTHLY':7}
    assert fixed['accepted_sources']==527 and 265+61+162+39==527
    assert s['calculation_grids']['daily_sources']==265+32==297
    assert s['calculation_grids']['monthly_sources']==61+162+7==230
    assert all(r['family']==group[r['source_id']] for r in roles)
    ordered=[]
    for r in roles:
        item={k:r[k] for k in ('source_id','family','formal_output_grid','source_version',
              'fixed_real_entry','fixed_real_version','roles','files_or_fields') if k in r}
        item['sector_target']='HISTORICAL_NASDAQ_ORDINARY'
        grid=r['formal_output_grid']
        src=r['source_id'].split(':')[-1]
        if grid=='DAILY':
            ref='ALL_CANDIDATES_BY_OWN_DAILY_RANK_NODE_AND_FROZEN_POLICY'
        elif src in ('MomRev','MomVol','FirmAgeMom'):
            ref='COMPLETE_OWN_MONTH_NASDAQ_REFERENCE_POOL_WHERE_OPERATOR_REQUIRES_RANK'
        elif src in ('MeanRankRevGrowth','RDAbility'):
            ref='COMPLETE_OWN_DATE_REFERENCE_POOL_WITH_ARY_VINTAGE_AND_DATE_SPECIFIC_CLOCK'
        elif src=='BetaTailRisk':
            ref='SEPARATE_COMPLETE_CONTEMPORANEOUS_NATIVE_MARKET_CENSUS'
        else:
            ref='TARGET_OWN_OBSERVED_HISTORY'
        item.update(reference_scope=ref,accepted_full_period_output=False)
        ordered.append(item)
    output('source_schedule.json',dict(status='PLANNING_ONLY',source_counts={'daily':32,'monthly':7},sources=ordered,
        study_period=s['study_output_period'],daily_sessions=c135['sessions'],
        monthly_grid=[dict(period=m['period'],score=m['decision_at'],eligible=m['eligible_natives'],
          keys_remaining_group=7*m['eligible_natives'],unknown_excluded_from_required_key_axis=m['unknown_outside_required_axis'])
          for m in monthly['months']],
        monthly_full_keys=7*489677,daily_year_control_commits=years,
        daily_observed_eligibility_status='using produced census controls only; 2020 current independent acceptance',
        daily_projected_keys_if_local_commit_census_is_adopted=32*sum(x['counts']['ELIGIBLE'] for x in years.values())
          if len(years)==16 else None,
        daily_reference_dates_also_include_prehistory=True,
        observed_years=len(years),observed_sessions=sum(x['sessions'] for x in years.values()),
        unaffected_202012_fixed_REAL_source_acceptance=True))
    q=d67meta['stage1_market']
    h=d67meta['stage2_history']
    tail=d67meta['stage3_beta']
    output('READSET_AND_BUDGET.json',dict(status='NOT_AN_EXECUTION_RELEASE',prepared_data_body_opens=0,
      price_or_fiscal_values_computed=0,
      last_controller_summary_note='The remaining39 row in this old progress index predates the observed D73/D78/D82/D88 and C136/C137 controls.',
      actual_pilot_receipts=dict(D66=both['status'],D70_C86_C87=market['status'],D82=history['status'],
                 D88=ninety['status'],D88_real_A_B_arms=d88['arms'],D73=archive['status'],D78=quote_acceptance['status'],
                 C136_C137_2020=stock_2020['status'],Beta_202012=beta['status'],
                 Beta_V2_policy=beta_policy['status'],D107=d107['status']),
      stage1=dict(integrate_cache_manifest_first=True, D78_existing_cache_bytes=quotes['total_new_output_bytes'],
             bucket08_existing_cache_bytes=q['bucket08_cache_encoded_bytes'],
             old_raw_63_body_ceiling_reference=q['original_quote_body_bytes'],
             old_raw_63_footer_reference=q['original_quote_footer_header_bytes'],
             old_raw_fallback_automatically_authorized=False, worker_RSS_proposal=1<<30,arrow_threads=2,
             d67_pilot_per_bucket_output_control_bytes=d67meta['limits']['per_bucket_output'],
             future_reference_cache_projection_body_bytes=None,
             identification='Price cache role pin -> exact batch month/date/RG/field coverage -> only then residual spans'),
      stage2=dict(reuse_d73_raw_ARY_tapes=True,prepared_pilot_objects=d88['prepared_objects'],
             prepared_pilot_bytes=d88['prepared_bytes'],node_pilot_n=d88['declared_nodes'],
             old_v21_raw_floor_not_current_readset=h['G5_v21_compressed_floor'],
             production_additional_prepared_bytes=None,pilot_observed_peak_RSS_bytes=d88['rss_bytes'],
             prewarm_requirements=d62meta['coverage'], worker_RSS_proposal=2<<30,arrow_threads=2),
      stage3=dict(reuse_v2_legacy_only_as_inputs=True,old_backbone_market_months=277,
             extended_candidate_market_months=tail['candidate_market_months'],
             legacy_market_native_total=tail['legacy_full_native'],
             legacy_pinned_candidate_tail_bytes=tail['legacy_reference_values_bytes'],
             beta_2021plus_exact_prepared_bytes=None,worker_RSS_proposal=1<<30,arrow_threads=2),
      free_bytes_observed=shutil.disk_usage(H).free,reserve_bytes=8<<30,
      global_capacity_accepted=False,priority=['publish a joined schedule and rank-node keys from qualification controls',
            'bind projected prepared caches and propose first approved shard separately',
            'frozen readback+differential acceptance before any full period production'],
      evidence=USED))
    print('D130_SCOPE',len(roles),len(years),sum(x['sessions'] for x in years.values()),7*489677,len(USED))


if __name__=='__main__':
    main()
