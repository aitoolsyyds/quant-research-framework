"""Native annual fact preparation; company notices affect dependent facts, never prices."""
import pandas as pd

from sharadar_adapter import asset_growth, available_after


def asset_at_score(facts, clock, sessions, notices, overlay):
    """Same-issuer facts must be supplied explicitly; no automatic cross-class inference."""
    initial=asset_growth(facts,clock,sessions,prepared_availability=True)
    if initial['status']!='computed_engineering':return initial
    rows=facts.loc[facts.reportperiod.isin(initial['reportperiods'])].copy()
    affected=rows.reportperiod.eq(overlay['reportperiod']) & rows.issuer_key.eq(overlay['security_id'])
    if affected.any():
        notice_clock=pd.Timestamp(overlay['nonreliance_at_utc'])
        corrected_date=overlay['corrected_10K_acceptance_utc'][:10]
        corrected_at=available_after(pd.Series([corrected_date]),sessions).iloc[0]
        if clock>=notice_clock:
            if pd.isna(corrected_at) or clock<corrected_at:
                rows=rows.loc[~affected]
                # Do not silently fall back to an older consecutive pair during a reliability hold.
                return {'status':'known_dependent_asset_nonreliance','raw_value':None}
            rows.loc[affected,'assets']=overlay['corrected_assets']
            rows.loc[affected,'date']=corrected_date
            rows.loc[affected,'available_at']=corrected_at
    result=asset_growth(rows,clock,sessions,prepared_availability=True)
    if result['status']!='computed_engineering':return result
    selected=rows.loc[rows.reportperiod.isin(result['reportperiods'])]
    # Unknown scope is held only when a selected fact precedes an available notice.
    # This is a review status, not an assertion every notice restates Assets.
    identity=str(selected.issuer_key.iloc[0]).split(':')[-1]
    relevant=notices.loc[notices.permaticker.astype(str).eq(identity)].copy()
    if not relevant.empty:
        relevant['available_at']=pd.to_datetime(relevant.available_at,utc=True)
        relevant=relevant.loc[relevant.available_at.notna() & relevant.available_at.le(clock)]
        if not relevant.empty and (pd.to_datetime(selected.date)<pd.to_datetime(relevant.filing_date).max()).any():
            return {'status':'dependent_financial_notice_scope_review','raw_value':None,'selected_reportperiods':result['reportperiods']}
    result['historical_currency_status']='snapshot_currency_consistent_not_proven_historically_constant'
    return result


def build_asset_batch(eligibility, annual, sessions, clocks, notices, overlay):
    """All requested denominator keys retained; direct native facts only until issuer bridges accepted."""
    annual=annual.copy()
    for col in ['date','reportperiod']:
        annual[col]=pd.to_datetime(annual[col]).dt.strftime('%Y-%m-%d')
    annual['available_at']=pd.to_datetime(annual.available_after_close_utc,utc=True)
    annual['currency']=annual.currency_metadata_at_snapshot
    annual['issuer_key']='SHARADAR:'+annual.permaticker.astype(str)
    grouped={int(k):v.sort_values('reportperiod') for k,v in annual.groupby('permaticker')}
    notices=notices.copy()
    notices['available_at']=available_after(notices.filing_date,sessions)
    notice_groups={str(k):v for k,v in notices.groupby('permaticker')}
    empty_notices=notices.iloc[:0]
    records=[]
    for row in eligibility.itertuples():
        base={'security_id':row.security_id,'permaticker':int(row.permaticker),'score_month':int(row.score_month),
              'factor_id':'AssetGrowth','signal_available_at':clocks[int(row.score_month)].isoformat(),'raw_value':float('nan')}
        if not row.eligible:
            base['factor_input_reason']=row.eligibility_reason
        elif int(row.permaticker) not in grouped:
            base['factor_input_reason']='no_direct_ARY_pending_explicit_issuer_bridge'
        else:
            facts=grouped[int(row.permaticker)]
            result=asset_at_score(facts,clocks[int(row.score_month)],sessions,notice_groups.get(str(row.permaticker),empty_notices),overlay)
            base.update(result)
            base['factor_input_reason']=result['status'] if result['raw_value'] is None else ''
            base['raw_value']=float('nan') if result['raw_value'] is None else result['raw_value']
        records.append(base)
    return pd.DataFrame(records)


def build_asset_batch_vectorized(eligibility, annual, sessions, clocks, notices, overlay):
    """Same-native-class version of the kernel, using monthly keyed joins, not calendar sorts."""
    import numpy as np
    facts=annual.copy()
    for name in ['date','reportperiod']:
        facts[name]=pd.to_datetime(facts[name]).dt.strftime('%Y-%m-%d')
    facts['available_at']=pd.to_datetime(facts.available_after_close_utc,utc=True)
    facts['year']=pd.to_numeric(facts.fiscalperiod.str.extract(r'^(\d{4})-FY$')[0],errors='coerce')
    facts=facts.sort_values('reportperiod')
    notices=notices.copy();notices['available_at']=available_after(notices.filing_date,sessions)
    outputs=[]
    for month,base in eligibility.groupby('score_month',sort=False):
        clock=clocks[int(month)];base=base.copy();usable=facts.loc[facts.available_at.le(clock)].copy()
        usable['vintage_count']=usable.groupby(['permaticker','fiscalperiod']).permaticker.transform('size')
        latest=usable.groupby('permaticker',sort=False).tail(1).copy()
        latest['previous_year']=latest.year-1
        previous=usable.drop_duplicates(['permaticker','year'],keep='last')
        # Preserve missing prior keys with a left join from the current-year list.
        columns=['permaticker','assets','date','reportperiod','year','currency_metadata_at_snapshot','available_at','vintage_count']
        current=latest[columns+['previous_year']]
        prior=previous[columns].rename(columns={x:x+'_prior' for x in columns if x!='permaticker'})
        pair=current.merge(prior,left_on=['permaticker','previous_year'],right_on=['permaticker','year_prior'],how='left',validate='one_to_one')
        a=pd.to_numeric(pair.assets,errors='coerce');b=pd.to_numeric(pair.assets_prior,errors='coerce')
        gap=(pd.to_datetime(pair.reportperiod)-pd.to_datetime(pair.reportperiod_prior)).dt.days
        pair['raw_value']=a/b-1
        pair['factor_input_reason']=''
        pair.loc[pair.year_prior.isna(),'factor_input_reason']='nonconsecutive_annual_periods'
        pair.loc[~gap.between(350,380)&pair.year_prior.notna(),'factor_input_reason']='annual_period_change_or_gap'
        currency=pair.currency_metadata_at_snapshot
        pair.loc[pair.year_prior.notna()&(currency.isna()|currency.eq('')|currency.ne(pair.currency_metadata_at_snapshot_prior)),'factor_input_reason']='annual_currency_mismatch_or_missing'
        pair.loc[pair.year_prior.notna()&(~np.isfinite(a)|~np.isfinite(b)|(b<=0)|(a<0)),'factor_input_reason']='invalid_assets'
        pair.loc[(pair.vintage_count>1)|(pair.vintage_count_prior>1),'factor_input_reason']='ambiguous_available_annual_vintages'
        active=notices.loc[notices.available_at.le(clock)].groupby('permaticker').filing_date.max()
        notice_date=pair.permaticker.map(active)
        dependent=notice_date.notna() & (pair.date.lt(notice_date.fillna(''))|pair.date_prior.lt(notice_date.fillna('')))
        pair.loc[dependent,'factor_input_reason']='dependent_financial_notice_scope_review'
        # Known primary correction/hold evaluated only on the selected pair by the shared kernel.
        native_id=int(overlay['security_id'].split(':')[-1])
        affected=pair.permaticker.eq(native_id)&(pair.reportperiod.eq(overlay['reportperiod'])|pair.reportperiod_prior.eq(overlay['reportperiod']))
        for idx in pair.index[affected]:
            f=facts.loc[facts.permaticker.eq(native_id)].copy();f['issuer_key']=overlay['security_id'];f['currency']=f.currency_metadata_at_snapshot
            value=asset_at_score(f,clock,sessions,notices,overlay)
            pair.loc[idx,'raw_value']=value['raw_value']
            pair.loc[idx,'factor_input_reason']='' if value['raw_value'] is not None else value['status']
        pair.loc[pair.factor_input_reason.ne(''),'raw_value']=np.nan
        keep=['permaticker','raw_value','factor_input_reason','date','date_prior','reportperiod','reportperiod_prior']
        out=base.merge(pair[keep],on='permaticker',how='left',validate='many_to_one')
        out['factor_input_reason']=out.factor_input_reason.fillna('no_direct_ARY_pending_explicit_issuer_bridge')
        out.loc[~out.eligible,'factor_input_reason']=out.loc[~out.eligible,'eligibility_reason']
        out.loc[~out.eligible,'raw_value']=np.nan
        out['factor_id']='AssetGrowth';out['signal_available_at']=clock.isoformat()
        out['historical_currency_status']='snapshot_currency_only_history_not_proven'
        outputs.append(out)
    return pd.concat(outputs,ignore_index=True)
