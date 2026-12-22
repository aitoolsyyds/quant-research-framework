"""Complete only the pending IPC pair comparison. Prior source checks stay frozen."""
import json
import os
from time import monotonic
import traceback

import verify as v


def main():
    start=monotonic()
    v.pa.set_cpu_count(2);v.pa.set_io_thread_count(2)
    rd=v.Reader()
    checkpoint=v.H/'attempt3_result.json'
    prior=json.loads(checkpoint.read_bytes())
    required={'D57_exact_role_rg_column_ranges_once_each','D56_all_350_current_source_stats_and_175_role_pairs',
              'all_722_ordinal_axes_exact_unique_order','all_21660_numeric_cells_quality_and_scale_consistent',
              'all_722_actual_clocks_null_and_strict_next_model_matches',
              '609_direct_113_held_and_no_historical_currency_guesses','all_722_AR_vintages_preserved',
              '121_notice_candidate_rows_remain_unresolved','sample_no_native_substitution_114116_at_201801'}
    try:
        v.require(required <= set(prior['assertions']) and prior['original_source_body_opens']==0,
                  'INSUFFICIENT_PRIOR_INDEPENDENT_QA')
        m55,m57=(v.manifest(rd,p) for p in (v.D55,v.D57))
        loc=v.D55/'run_v2/candidate_locators.ndjson'
        locs=v.by_ordinal([json.loads(line) for line in rd.read(loc,m55[loc]).splitlines()])
        parts={r['part_id'] for r in locs.values()}
        base=v.D57/'run_v1'
        facts,quality=(rd.table(base/f,m57[base/f]) for f in ('candidate_facts.parquet','candidate_field_quality.parquet'))
        ipc=v.verify_commit_pairs(rd,m57,parts,base,facts,quality,locs)
        result=dict(status='PASS_SUPPLEMENT_175_ATOMIC_PAIRS_AND_ALL_TYPED_CELLS',
                    reference_assertions=prior['assertions'],atomic_commit=ipc)
    except BaseException:
        result=dict(status='FAILED',error=traceback.format_exc())
    result.update(pid=os.getpid(),seconds=monotonic()-start,peak_rss_bytes=v.rss(),
        assertions=rd.assertions,physical_input_bytes=dict(rd.physical),expanded_buffer_bytes=dict(rd.expanded),
        cumulative_budgeted_bytes=dict(rd.previous+rd.physical+rd.expanded),
        source_or_key_opens=0,source_stats_this_phase=0,formula_runs=0,labels=0,effect_tests=0)
    with (v.H/'supplement_result.json').open('x') as f:
        json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
    print(json.dumps({k:result[k] for k in ('status','pid','seconds','peak_rss_bytes','cumulative_budgeted_bytes')},ensure_ascii=False))
    if result['status']=='FAILED':
        raise SystemExit(result['error'])


if __name__=='__main__':
    main()
