"""Native annual fact preparation; company notices affect dependent facts, never prices."""
import pandas as pd

from sharadar_adapter import asset_growth, available_after


def asset_at_score(facts, clock, sessions, notices, overlay):
    """Same-issuer facts must be supplied explicitly; no automatic cross-class inference."""
    initial=asset_growth(facts,clock,sessions)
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
    result=asset_growth(rows,clock,sessions)
    if result['status']!='computed_engineering':return result
    selected=rows.loc[rows.reportperiod.isin(result['reportperiods'])]
    # Unknown scope is held only when a selected fact precedes an available notice.
    # This is a review status, not an assertion every notice restates Assets.
    identity=str(selected.issuer_key.iloc[0]).split(':')[-1]
    relevant=notices.loc[notices.permaticker.astype(str).eq(identity)].copy()
    if not relevant.empty:
        relevant['available_at']=available_after(relevant.filing_date,sessions)
        relevant=relevant.loc[relevant.available_at.notna() & relevant.available_at.le(clock)]
        if not relevant.empty and (pd.to_datetime(selected.date)<pd.to_datetime(relevant.filing_date).max()).any():
            return {'status':'dependent_financial_notice_scope_review','raw_value':None,'selected_reportperiods':result['reportperiods']}
    result['historical_currency_status']='snapshot_currency_consistent_not_proven_historically_constant'
    return result


def build_asset_batch(eligibility, annual, sessions, clocks, notices, overlay):
    """All requested denominator keys retained; direct native facts only until issuer bridges accepted."""
    grouped={int(k):v for k,v in annual.groupby('permaticker')}
    records=[]
    for row in eligibility.itertuples():
        base={'security_id':row.security_id,'permaticker':int(row.permaticker),'score_month':int(row.score_month),
              'factor_id':'AssetGrowth','signal_available_at':clocks[int(row.score_month)].isoformat(),'raw_value':float('nan')}
        if not row.eligible:
            base['factor_input_reason']=row.eligibility_reason
        elif int(row.permaticker) not in grouped:
            base['factor_input_reason']='no_direct_ARY_pending_explicit_issuer_bridge'
        else:
            facts=grouped[int(row.permaticker)].copy()
            for col in ['date','reportperiod']:
                facts[col]=pd.to_datetime(facts[col]).dt.strftime('%Y-%m-%d')
            facts['issuer_key']=row.security_id
            facts['currency']=facts.currency_metadata_at_snapshot
            result=asset_at_score(facts,clocks[int(row.score_month)],sessions,notices,overlay)
            base.update(result)
            base['factor_input_reason']=result['status'] if result['raw_value'] is None else ''
            base['raw_value']=float('nan') if result['raw_value'] is None else result['raw_value']
        records.append(base)
    return pd.DataFrame(records)
