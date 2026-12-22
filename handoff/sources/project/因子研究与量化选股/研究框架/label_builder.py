"""Label assembly from accepted economic-wealth valuations, separate from score inputs.
Does not infer prices, fabricate terminal proceeds, or choose an event-valuation policy.
"""
import numpy as np
import pandas as pd

from evaluation import KEY, LABEL_COLUMNS, validate_labels

PLAN_COLUMNS = KEY + ['horizon_id','signal_available_at','expected_entry_at','expected_exit_at']
WEALTH_COLUMNS = KEY + ['horizon_id','entry_at','exit_at','entry_wealth','exit_wealth',
                        'currency','valuation_status','valuation_policy_id','source_evidence_ref']


def build_labels_from_wealth(plans, valuations, *, as_of, accepted_policy_id, expected_horizons):
    """Produce one status-bearing label per planned key, without dropping missing wealth.
    Accepted valuations must already reconcile all dividends/splits/stock/CVR rights.
    Nominal research wealth and actual ledger cash availability remain separate.
    """
    if set(plans.columns) != set(PLAN_COLUMNS) or set(valuations.columns) != set(WEALTH_COLUMNS):
        raise ValueError('explicit plan and separate economic-wealth schemas required')
    keys=KEY+['horizon_id']
    if plans[keys].isna().any().any() or valuations[keys].isna().any().any() or plans.duplicated(keys).any() or valuations.duplicated(keys).any():
        raise ValueError('missing or duplicate label/wealth keys')
    if set(map(tuple,valuations[keys].itertuples(index=False,name=None))) - set(map(tuple,plans[keys].itertuples(index=False,name=None))):
        raise ValueError('wealth record outside declared label plans')
    statuses=['accepted_economic_wealth','delisted_unresolved','action_unresolved','missing_quote','suspended','matured_missing']
    if not valuations.valuation_status.dropna().isin(statuses).all():
        raise ValueError('unknown economic-wealth status')
    if not accepted_policy_id:
        raise ValueError('event/dividend/cash valuation policy must be explicitly accepted')
    clock=pd.Timestamp(as_of)
    if clock.tzinfo is None:
        raise ValueError('label as-of must be timezone-aware')
    rows=plans.merge(valuations,on=keys,how='left',validate='one_to_one')
    for col in ['signal_available_at','expected_entry_at','expected_exit_at','entry_at','exit_at']:
        for value in rows[col].dropna():
            if pd.Timestamp(value).tzinfo is None:raise ValueError('naive label interval timestamp')
        rows[col]=pd.to_datetime(rows[col],utc=True)
    rows['label_as_of']=clock
    rows['return_unit']='decimal'
    rows['forward_return']=np.nan
    rows['label_status']='matured_missing'
    not_due=rows.expected_exit_at.gt(clock)
    rows.loc[not_due,'label_status']='not_matured'
    unresolved=['delisted_unresolved','action_unresolved','missing_quote','suspended']
    for status in unresolved:
        rows.loc[~not_due & rows.valuation_status.eq(status),'label_status']=status
    observed=~not_due & rows.valuation_status.eq('accepted_economic_wealth')
    if (rows.loc[observed,'valuation_policy_id'].ne(accepted_policy_id).any()
            or rows.loc[observed,'source_evidence_ref'].isna().any()
            or rows.loc[observed,'currency'].isna().any()):
        raise ValueError('observed wealth lacks accepted policy, currency or actual evidence reference')
    start=pd.to_numeric(rows.entry_wealth,errors='raise')
    end=pd.to_numeric(rows.exit_wealth,errors='raise')
    if (not np.isfinite(start.loc[observed]).all() or not np.isfinite(end.loc[observed]).all()
            or start.loc[observed].le(0).any() or end.loc[observed].lt(0).any()):
        raise ValueError('wealth units/values invalid; do not impute terminal wealth')
    if not (rows.loc[observed,'entry_at'].eq(rows.loc[observed,'expected_entry_at'])
            & rows.loc[observed,'exit_at'].eq(rows.loc[observed,'expected_exit_at'])).all():
        raise ValueError('wealth interval shortened or changed from the declared plan')
    rows.loc[observed,'forward_return']=end.loc[observed]/start.loc[observed]-1
    rows.loc[observed,'label_status']='valid'
    labels=validate_labels(rows[LABEL_COLUMNS],expected_horizons)
    audit=rows[keys+['valuation_status','valuation_policy_id','source_evidence_ref','currency']].copy()
    return labels,audit


def build_bound_labels(contract_path, destination):
    """File-bound formal builder, not admission of arbitrary in-memory source facts."""
    import json
    from pathlib import Path
    from evaluation import inspect_contract, read_bound_table, load_bound_signal_inputs, require_actual_signal_clock
    from readiness import bound_file, digest, ROOT
    admission=inspect_contract(contract_path,stage='label_build')
    if not admission['formal_research_allowed']:
        raise ValueError('label build blocked: ' + '; '.join(admission['reasons']))
    destination=Path(destination)
    if not destination.resolve().is_relative_to((ROOT/'research_labels').resolve()):
        raise ValueError('labels must stay physically separate under research_labels')
    contract=json.loads(Path(contract_path).read_text())
    _,eligible,schedule=load_bound_signal_inputs(contract)
    refs=contract['label_build_inputs']
    plans=read_bound_table(refs['label_plans'],PLAN_COLUMNS,KEY+['horizon_id'])
    valuations=read_bound_table(refs['economic_wealth'],WEALTH_COLUMNS,KEY+['horizon_id'])
    plans=require_actual_signal_clock(plans,schedule)
    if len(plans[KEY].drop_duplicates().merge(eligible,on=KEY,how='inner')) != len(plans[KEY].drop_duplicates()):
        raise ValueError('label plans include securities outside historical eligibility')
    horizon_ids=contract['decisions']['evaluation_rules']['value']['horizon_ids']
    expected=eligible.merge(pd.DataFrame({'horizon_id':horizon_ids}),how='cross')
    if set(map(tuple,plans[KEY+['horizon_id']].itertuples(index=False,name=None))) != set(map(tuple,expected.itertuples(index=False,name=None))):
        raise ValueError('plans must retain all eligible keys and horizons, not only future-observed names')
    policy=json.loads(bound_file(contract['valuation_policy']).read_text())
    if policy.get('status')!='ACCEPTED_RESEARCH_ECONOMIC_VALUATION_POLICY':
        raise ValueError('economic valuation policy not accepted')
    labels,audit=build_labels_from_wealth(plans,valuations,as_of=policy['as_of'],
                                        accepted_policy_id=policy['policy_id'],
                                        expected_horizons=contract['decisions']['evaluation_rules']['value']['horizon_ids'])
    destination.mkdir(parents=True,exist_ok=False)
    labels.to_csv(destination/'labels.csv',index=False,float_format='%.17g')
    audit.to_csv(destination/'wealth_audit.csv',index=False)
    manifest={'contract_sha256':digest(Path(contract_path)),'policy_ref':contract['valuation_policy'],
              'code_sha256':digest(Path(__file__)),'input_refs':refs,'rows':len(labels),
              'status_counts':{str(k):int(v) for k,v in labels.label_status.value_counts().items()},
              'file_sha256':{name:digest(destination/name) for name in ['labels.csv','wealth_audit.csv']},
              'contains_future_labels':True,'selection_input_allowed':False}
    (destination/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
    return destination
