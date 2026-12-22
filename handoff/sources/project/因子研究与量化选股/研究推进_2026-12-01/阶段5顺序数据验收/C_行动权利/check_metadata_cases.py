"""Local data arithmetic for the21 fully typed survivor-metadata windows, not factor labels."""
from pathlib import Path
from decimal import Decimal
import sys
import pandas as pd
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from build_c5 import write_json

def main():
    d=pd.read_parquet(HERE/'data/window_dispositions.parquet')
    links=pd.read_parquet(HERE/'data/all_interval_action_links.parquet')
    cases=[]
    for row in d.loc[d.data_status.eq('PASS_TYPED_ACTION_DATA_ONLY')].to_dict('records'):
        assert row['entry_quote_present'] and row['exit_quote_present']
        group=links.loc[links.period_id.eq(row['period_id']) & links.security_id.eq(row['security_id']) & links.horizon_id.eq(row['horizon_id'])]
        div=group.loc[group.action.eq('dividend') & group.date.gt(row['entry_date'])]
        cash=sum((Decimal(x) for x in div.value),Decimal(0))
        entry=Decimal(str(row['entry_open']));exit=Decimal(str(row['exit_open']))
        wealth=exit+cash
        cases.append({**{k:row[k] for k in ['security_id','period_id','horizon_id','entry_date','exit_date','entry_open','exit_open','entry_zero_volume','exit_zero_volume']},
            'dividend_USD_per_snapshot_share':str(cash),'wealth_USD_per_snapshot_share':str(wealth),'data_QA_return':str(wealth/entry-1),
            'all_action_types':sorted(group.action.unique()),'all_source_ordinals':group.source_record_ordinal.astype('int64').tolist(),
            'metadata_cash_or_share_additions':0,'scope':'DATA_QA_ONLY_CONDITIONAL_ON_SAME_SOURCE_COMPLETE_ACTION_HISTORY_NOT_EXECUTION_OR_ADOPTION'})
    assert len(cases)==21
    write_json('metadata_only_numeric_cases.json',{'status':'PASS_LOCAL_NUMERIC_DATA_QA_ONLY','case_count':len(cases),'cases':cases,
        'original_unit_error_flags_and_labels_changed':False,'no_full_label_generation':True,'future_use':'Controller independent acceptance and stage gates remain required'})
    print('PASS21 survivor metadata numeric cases, no full labels or effects')
if __name__=='__main__':main()
