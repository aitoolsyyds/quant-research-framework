"""Freeze exact four-source metadata and reuse-only production/independent plans."""
from fractions import Fraction
import json
from pathlib import Path
from decimal import Decimal
import sys

from statistics_lane import H,setup,bound,pin,require

SPECS={
 'gmar_ch5':dict(current='gross profit / sales',operation='current ratio minus lag60 ratio',
    fields={'gross_profit':['gp (ARY first)','revenue - cor (ARQ or annual true-null fallback)'], 'denominator':'revenue'},
    formula_lags=[0,60],count_strictly_above=60,arq_mode='strict consecutive four-quarter flows',
    ary_mode='as supplied annual flows',required_positive=['sales[0]','sales[60]'],ddof=None),
 'gpoa_ch5':dict(current='gross profit / assets',operation='current ratio minus lag60 ratio',
    fields={'gross_profit':['gp (ARY first)','revenue - cor (ARQ or annual true-null fallback)'], 'denominator':'assets (at_x)'},
    formula_lags=[0,60],count_strictly_above=60,arq_mode='strict four-quarter gross profit; endpoint asset stock',
    ary_mode='as supplied annual flows and endpoint stock',required_positive=['assets[0]','assets[60]'],ddof=None),
 'ocfq_saleq_std':dict(operation='sample SD of single-quarter operating cash flow / sales',
    fields={'numerator':'ncfo','denominator':'revenue'},
    formula_lags=list(range(0,48,3)),count_strictly_above=45,minimum_pairs=8,
    arq_mode='single exact calendar quarter per position; exclude source NULL or sales <= 0, keep valid zero ratio',
    ary_mode='explicit source NULL',ddof=1,constant='finite zero',
    unresolved='missing physical ncfo fallback IBQ+DP-WCAPT is unbound; quality failures HELD'),
 'saleq_su':dict(operation='(current year-over-year single-quarter sales change - past change mean) / past sample SD',
    fields={'series':'revenue in exact source currency, without normalization'},
    formula_lags=sorted(set(range(3,27,3))|set(range(15,39,3))|{0,12}),
    prior_delta_lags=list(range(3,27,3)),count_strictly_above=36,minimum_pairs=7,
    arq_mode='single quarters; current pair required, historical unmatched pairs omitted where source permits',
    ary_mode='explicit source NULL',ddof=1,constant='zero historical sample SD -> source NULL')
}


def compile_scope(b):
    p=b.plan
    stack=b.stack(p)
    records=[]
    for c in p['operator_cards']:
        s=stack.d51.base.B36.SPECS[c['source_id']]
        e=s['source_entry']
        require(c['formula_operator_pin']==s['operator'] and c['formula_context_pin']==s['context']
              and c['output_unit']=='DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO','D102_FROZEN_OPERATOR_AND_UNIT')
        bound(s['operator'])
        bound(s['context'])
        v=SPECS[e['name']]
        require(e['single_quarter']==(v['ddof']==1),'D102_EXACT_ARQ_MODE')
        records.append(dict(source_id=c['source_id'],source_version=c['source_version'],
             project_version=c['project_version'],registered_formula=e['original_formula'],
             adopted_source_receipts=s['root_receipts'],required_fields=c['effective_numeric_fields'],
             operator=s['operator'],context=s['context'],output_unit=c['output_unit'],
             output_component='raw_exact',ART_TTM_substitution=False,**v))
    p['independent_sample_interface']=b.independent_input_interface(p)
    keys=b.bucket.keys_for(p,p['targets'])
    buckets=b.bucket.layout(p)
    files=[p['reference_snapshot'],*(r for n in p['prepared_reads']['parts'] for r in n['files'].values())]
    require(len(keys)==10360 and len(buckets)==64 and len(files)==len({f['path'] for f in files})==709
        and sum(f['bytes'] for f in files)==350760923,'D102_EXACT_AFFINITY_AND_INPUTS')
    p.update(status='D102_PUBLIC_4_STAT_REAL_PENDING',dependency_pins=b.pins,
       key_schema=['security_id','source_id','period_id','component_id'],key_component='raw_exact',
       expected_keys_sha256=b.bucket.key_digest(keys),buckets=[dict(bucket=k,natives=len(n),keys=len(n)*4,
          keys_sha256=b.bucket.key_digest(b.bucket.keys_for(p,n))) for k,n in buckets.items()],
       runtime_resources='Inherited public-plan limits do not authorize full-pool computation. Set real RSS prospectively given D98 ARQ evidence.',
       real_prepared_opens=0,C102_sample_body_opens=0,real_value_body_opens=0,real_formula_calls=0)
    c=dict(status='D102_FOUR_PINNED_STATISTICS',sources=records,common=dict(
      field_origin='native USD/CAD/etc reporting currency as declared by supplier; no forced USD',
      scale_power10=0,fx=None,full_author_equivalence=False,
      clocks='field-local visible native latest filing; strict next XNAS close after filing day and model month end',
      clock_model='eligible report age +4 through +18 months; required clocks max; actual timestamps NULL',
      arithmetic='Fraction sums and ddof1 sample variance, Decimal precision 80 sqrt and final scaled statistic',
      raw_codec='irrational Decimal80 result encoded by exact Fraction of that finite Decimal; not exact radical',
      missing='NO forecast, substitute-quarter, TTM or fiscal-label repair. Source-defined sample omissions remain separate from quality/alias/clock HELD.',
      same_month_conflict='distinct present reports in the same dimension and month are unresolved',
      note='Calendar count is report-month span, not finite observation count. Strict consecutive four quarters applies to 5-year changes; both statistics resolve fixed single-quarter positions.'))
    return p,c


def estimate_d99_resources():
    base=H.parent/'D_财报47完整月池实际演算_v101/readback.json'
    small=H.parent/'D_财报8年季混合内存预算恢复_v98/readback.json'
    br=base.read_bytes()
    sr=small.read_bytes()
    b=json.loads(br)
    s=json.loads(sr)
    rows=b['selected_records']
    require(rows==231881 and b['prepared_bytes']==s['completed_run_reads']==350760923,'D102_D99_RESOURCE_BASIS')
    def sizes(n):
        fact={f'b{i}':None for i in range(14)}|{f'v{i}':Decimal('1.000000000000000000') for i in range(n)}
        quality={f'q{i}':0 for i in range(11+2*n)}
        return sys.getsizeof(fact),sys.getsizeof(quality),sys.getsizeof(fact['v0'])
    old,new=sizes(13),sizes(25)
    added_per_row=(new[0]-old[0])+(new[1]-old[1])+(25-13)*new[2]
    high=b['producer_peak_rss_bytes']+rows*added_per_row
    empirical=b['producer_peak_rss_bytes']+round(Fraction(
      b['producer_peak_rss_bytes']-s['peak_rss_bytes'],13-6)*(25-13))
    output_scale=round(Fraction(b['output_bytes'],b['keys'])*194250)
    return dict(status='PLANNING_ESTIMATE_ONLY_NO_D99_PAYLOAD_READ',
       source_pins=[pin(base,br),pin(small,sr)],input_objects=709,input_bytes=350760923,
       selected_rows_proxy=rows,fields_old=13,fields_new=25,
       prior_rss_bytes={'JKP47_13_fields':b['producer_peak_rss_bytes'],'OSAP8_6_fields':s['peak_rss_bytes']},
       python_container_bytes={'13_fields':old,'25_fields':new,'delta_row_bytes':added_per_row},
       rss_estimate_empirical_slope_bytes=empirical,rss_estimate_row_size_proxy_bytes=high,
       proposed_4Gib_rss_headroom_vs_row_model=(4<<30)-high,
       linear_output_density_bytes=output_scale,
       caution='Measured 6/13-field peaks are for different operators. Row model omits allocator, data sparsity, dependency objects and per-bucket work. '
               '4Q lineage changes compression, so the scaled output density is not a cap proof. Review actual RSS/output while keeping limits; no extra reads authorized here.',
       new_payload_reads=0)


if __name__=='__main__':
    b=setup()
    p,c=compile_scope(b)
    b.d92.write_json(H/'execution_plan.json',p)
    b.d92.write_json(H/'source_specs.json',c)
    b.d92.write_json(H/'c102_sample_interface.json',p['independent_sample_interface'])
    b.d92.write_json(H/'D99_resource_estimate.json',estimate_d99_resources())
    print('D102_SCOPE',len(p['sources']),p['expected_keys'],p['expected_keys_sha256'])
