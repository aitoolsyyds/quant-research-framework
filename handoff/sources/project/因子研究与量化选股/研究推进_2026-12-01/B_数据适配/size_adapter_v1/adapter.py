"""Two distinct size diagnostic measures with finite carry budgets and native-key timing."""
import sys
from pathlib import Path
import numpy as np,pandas as pd
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parents[4]
sys.path.insert(0,str(ROOT/'因子研究与量化选股/研究框架'))
from sharadar_adapter import available_after
VERSION='size-diagnostic-v1'


def prepare_sources(vendor,shares,prices,sessions):
    outputs=[]
    for source,datecol in [(vendor,'date'),(shares,'date'),(prices,'date')]:
        d=source.copy();d[datecol]=pd.to_datetime(d[datecol]);d['available_at']=available_after(d[datecol],sessions)
        d['lastupdated']=pd.to_datetime(d.lastupdated)
        outputs.append(d)
    outputs[1].loc[~outputs[1].dimension.eq('ARQ'),'available_at']=pd.NaT
    return outputs


def latest(d,pid,clock,kind):
    rows=d.loc[d.permaticker.eq(pid)&d.available_at.notna()&d.available_at.le(clock)]
    if kind=='shares':rows=rows.loc[rows.dimension.eq('ARQ')]
    if rows.empty:return None
    keys=['available_at','date']+(['reportperiod'] if kind=='shares' else [])
    chosen=rows.sort_values(keys).iloc[-1]
    tied=rows.loc[rows.available_at.eq(chosen.available_at)&rows.date.eq(chosen.date)]
    if kind=='shares':tied=tied.loc[tied.reportperiod.eq(chosen.reportperiod)]
    if len(tied)>1:raise ValueError('ambiguous latest source key;no silent duplicate resolution')
    return chosen


def calculate_size_diagnostics(vendor,shares,prices,sessions,cohort,score_times,policy):
    """Sources are fixed-snapshot samples;never imply complete daily marketcap coverage."""
    cal=sessions.sort_values('session_date').copy();cal.session_date=pd.to_datetime(cal.session_date)
    day_index={pd.Timestamp(x).normalize():i for i,x in enumerate(cal.session_date)}
    closes=pd.to_datetime(cal.close_at,utc=True)
    def age(date,clock):
        score_day=cal.loc[closes.le(clock),'session_date'].max()
        if pd.isna(score_day) or pd.Timestamp(date).normalize() not in day_index:return None
        return day_index[pd.Timestamp(score_day)]-day_index[pd.Timestamp(date).normalize()]
    def finite(x,positive=True):
        try:return np.isfinite(float(x)) and (float(x)>0 if positive else float(x)>=0)
        except (TypeError,ValueError):return False
    def warning(row,clock):return bool(row is not None and row.lastupdated.date()>clock.date())
    records=[]
    for clock in map(pd.Timestamp,score_times):
        if clock.tzinfo is None:raise ValueError('score_at must have timezone')
        for item in cohort.itertuples(index=False):
            pid=int(item.permaticker)
            v=latest(vendor,pid,clock,'vendor');s=latest(shares,pid,clock,'shares');p=latest(prices,pid,clock,'price')
            rec={'security_id':'SHARADAR:'+str(pid),'permaticker':pid,'ticker':item.ticker,'score_at':clock,'snapshot_id':'sharadar-full-history-2026-12-01-fixed-snapshot',
                 'implementation_version':VERSION,'vendor_reported_marketcap_snapshot_USD':np.nan,'ar_share_price_size_proxy_USD':np.nan,
                 'vendor_missing_reason':'','proxy_missing_reason':'','historical_industry':None,'industry_missing_reason':'UNKNOWN_HISTORICAL_INDUSTRY',
                 'historical_eligibility_evaluated':False,'strict_PIT_vintage_verified':False,'vendor_source_scope':'LIMITED_REUSED_DAILY_SAMPLE_NOT_COMPLETE','proxy_me_scope':'ENTITY_SHARE_PRIMARY_PRICE_PROXY_NOT_CERTIFIED_CLASS_OR_FIRM_ME'}
            rec.update(vendor_source_date=pd.NaT,vendor_available_at=pd.NaT,vendor_age_sessions=np.nan,vendor_lastupdated=pd.NaT,vendor_revision_warning=False,vendor_marketcap_source_millions=np.nan,
                share_filing_date=pd.NaT,share_reportperiod=pd.NaT,share_available_at=pd.NaT,share_age_days=np.nan,share_report_age_days=np.nan,share_lastupdated=pd.NaT,share_revision_warning=False,
                sharesbas_source=np.nan,sharefactor_source=np.nan,share_currency_source=None,share_dimension_source=None,price_source_date=pd.NaT,price_available_at=pd.NaT,price_age_sessions=np.nan,price_lastupdated=pd.NaT,price_revision_warning=False,price_close_source=np.nan,proxy_available_at=pd.NaT)
            if v is None:rec['vendor_missing_reason']='NO_AVAILABLE_VENDOR_ROW_IN_SAMPLE'
            else:
                a=age(v.date,clock);rec.update(vendor_source_date=v.date,vendor_available_at=v.available_at,vendor_age_sessions=a,
                    vendor_lastupdated=v.lastupdated,vendor_revision_warning=warning(v,clock),vendor_marketcap_source_millions=v.marketcap)
                if a is None:rec['vendor_missing_reason']='VENDOR_DATE_NOT_SESSION'
                elif a>policy['vendor_max_age_sessions']:rec['vendor_missing_reason']='VENDOR_ROW_STALE'
                elif not finite(v.marketcap):rec['vendor_missing_reason']='INVALID_VENDOR_MARKETCAP'
                else:rec['vendor_reported_marketcap_snapshot_USD']=float(v.marketcap)*1_000_000
            errors=[]
            if s is None:errors.append('NO_ARQ_SHARE_AVAILABLE_IN_REUSED_SAMPLE')
            else:
                share_age=(clock.date()-s.date.date()).days
                report_date=pd.Timestamp(s.reportperiod);report_age=(clock.date()-report_date.date()).days
                rec.update(share_filing_date=s.date,share_reportperiod=report_date,share_available_at=s.available_at,share_age_days=share_age,share_report_age_days=report_age,
                    share_lastupdated=s.lastupdated,share_revision_warning=warning(s,clock),sharesbas_source=s.sharesbas,sharefactor_source=s.sharefactor,
                    share_currency_source=s.currency_metadata_at_snapshot,share_dimension_source=s.dimension)
                if share_age>policy['share_max_age_calendar_days']:errors.append('SHARES_STALE')
                if report_age>policy['report_max_age_calendar_days']:errors.append('SHARE_REPORT_STALE')
                if report_age<0:errors.append('FUTURE_REPORTPERIOD')
                if not finite(s.sharesbas):errors.append('INVALID_SHARES')
                if not finite(s.sharefactor) or float(s.sharefactor) not in policy['allowed_sharefactor_values']:errors.append('SHAREFACTOR_PRECISION_OR_UNIT_NOT_ACCEPTED')
                if s.currency_metadata_at_snapshot!=policy['proxy_currency']:errors.append('CURRENCY_SCOPE_NOT_ACCEPTED')
            if p is None:errors.append('NO_AVAILABLE_PRICE')
            else:
                a=age(p.date,clock);rec.update(price_source_date=p.date,price_available_at=p.available_at,price_age_sessions=a,price_lastupdated=p.lastupdated,
                    price_revision_warning=warning(p,clock),price_close_source=p.close)
                if a is None:errors.append('PRICE_DATE_NOT_SESSION')
                elif a>policy['price_max_age_sessions']:errors.append('PRICE_STALE')
                if not finite(p.close):errors.append('INVALID_PRICE')
            if not errors:
                rec['ar_share_price_size_proxy_USD']=float(s.sharesbas)*float(p.close)*float(s.sharefactor)
                rec['proxy_available_at']=max(s.available_at,p.available_at)
            rec['proxy_missing_reason']=';'.join(errors)
            records.append(rec)
    out=pd.DataFrame(records)
    for col in [x for x in out if x.endswith('_available_at')]+['vendor_lastupdated','share_lastupdated','price_lastupdated']:
        if col in out:out[col]=pd.to_datetime(out[col],utc=col.endswith('_available_at'))
    return out
