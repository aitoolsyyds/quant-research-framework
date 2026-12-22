"""True pair native proof -> endpoint subset; never manufacture a per-day compute0."""
from pathlib import Path

def endpoint_source(pair_plan,launch,exit,result,day,expected_argv):
 assert day in pair_plan['days']and len(pair_plan['days'])==2 and pair_plan['keys']==214
 assert type(exit['native_exit'])is int and exit['native_exit']==0 and exit['source']=='OWN_SUBPROCESS_WAIT'and exit['reason']is None
 assert exit['pid']==launch['pid']==result['pid']and exit['identity']==launch['identity']and launch['argv']==expected_argv
 assert launch['rss_cap']==1<<30 and exit['peak_sampled_rss']<=1<<30 and result['keys']==214 and result['same_runtime_and_pool']is True and result['book_constructed']is False and result['cold_QA_called']is False
 records=[r for r in result['days']if r['day']==day];assert len(records)==1 and {r['day']for r in result['days']}==set(pair_plan['days'])
 return dict(kind='TRUE_PAIR_NATIVE_ENDPOINT_SUBSET_V1',true_pair_compute_pid=exit['pid'],true_pair_compute_keys=214,endpoint=day,endpoint_keys=107,day_receipt=records[0]['receipt'],original_block_plan=pair_plan['original_block_plan'],native_compute_identity=launch['identity'],no_synthetic_per_day_native_exit=True,requires_original107_fullgrid_cold_check=True,requires_explicit_parent_queue_adoption=True,not_full_original428_block=True)

def merge_source(pair_plan,endpoint_sources,commits,uncomputed_days):
 assert set(endpoint_sources)==set(commits)==set(pair_plan['days']);assert set(pair_plan['days']).isdisjoint(uncomputed_days)
 for day,source in endpoint_sources.items():assert source['kind']=='TRUE_PAIR_NATIVE_ENDPOINT_SUBSET_V1'and source['endpoint']==day and source['endpoint_keys']==107 and source['true_pair_compute_keys']==214
 return dict(kind='PAIR_COLD_INPUT_ADOPTION_REQUIRED_NO_RECOMPUTE',original_block_plan=pair_plan['original_block_plan'],completed_endpoints={d:dict(source=endpoint_sources[d],cold_commit=commits[d])for d in pair_plan['days']},uncomputed_endpoints=list(uncomputed_days),original_full_block_key_count=428,full_block128_and_original_gold_still_required=True,old_single_date_native_verifier_must_not_be_reused=True,formal_credit=0)
