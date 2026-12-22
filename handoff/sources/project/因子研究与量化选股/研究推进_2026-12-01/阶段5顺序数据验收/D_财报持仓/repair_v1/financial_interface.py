"""D5 typed native facts and PIT guards. No factor, ranking, or return code."""
from decimal import Decimal, InvalidOperation
import re
import sys
from pathlib import Path
import pandas as pd
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parents[5]
sys.path.insert(0,str(ROOT/'因子研究与量化选股/研究框架'))
from sharadar_adapter import available_after
VERSION='D5.financial-interface.1.1'
EMPTY={'','nan','NaN','None','null','NULL'}
def decimal_value(value):
 if value is None or str(value).strip() in EMPTY:return None,'missing_source'
 try:v=Decimal(str(value).strip())
 except InvalidOperation:return None,'invalid_numeric_token'
 if not v.is_finite():return None,'nonfinite_numeric'
 return v,''
def positive_denominator(value):
 v,reason=decimal_value(value)
 return (v,reason) if reason else ((v,'') if v>0 else (None,'nonpositive_denominator'))
def consecutive_periods(rows,dimension):
 """Validate selected history, never fill gaps or derive a feature."""
 if dimension not in ('ARY','ARQ'):return False,'explicit_annual_or_quarter_required'
 if not rows:return False,'missing_history'
 if len({(r['security_id'],r['currency']) for r in rows})!=1:return False,'identity_or_currency_change'
 keys=[];ends=[]
 for r in rows:
  if r['dimension']!=dimension:return False,'mixed_dimension'
  m=re.fullmatch(r'(\d{4})-(FY|Q[1-4])',r['fiscalperiod'])
  if not m:return False,'invalid_fiscalperiod'
  if dimension=='ARY' and m[2]!='FY':return False,'not_fiscal_year'
  if dimension=='ARQ' and m[2]=='FY':return False,'not_fiscal_quarter'
  q=4 if m[2]=='FY' else int(m[2][1]);keys.append(int(m[1]) if dimension=='ARY' else int(m[1])*4+q-1)
  ends.append(pd.Timestamp(r['reportperiod']))
 if len(set(keys))!=len(keys):return False,'duplicate_fiscal_period'
 order=sorted(range(len(keys)),key=lambda i:keys[i]);keys=[keys[i] for i in order];ends=[ends[i] for i in order]
 if any(b-a!=1 for a,b in zip(keys,keys[1:])):return False,'missing_fiscal_period'
 lo,hi=(350,380) if dimension=='ARY' else (60,120)
 if any(not lo<=(b-a).days<=hi for a,b in zip(ends,ends[1:])):return False,'period_length_change'
 return True,''
def normalize_facts(frame,field_cards,master,sessions,decision_at,notices,asset_overlay):
 """Output long-form facts with reasons; retained raw source string; no label fields.

 This validates native as-reported facts, not equivalence to any author helper.
 Master currency is a snapshot qualifier. No cross-class issuer bridge or FX rewrite.
 """
 clock=pd.Timestamp(decision_at)
 if clock.tzinfo is None:raise ValueError('timezone-aware decision_at required')
 keys=['ticker','dimension','date','reportperiod'];p=frame.reset_index(drop=True).copy()
 if not set(keys+['fiscalperiod']).issubset(p):raise ValueError('source identity/period columns required')
 dup=p.duplicated(keys,keep=False);mapping={}
 for ticker,g in master.groupby('ticker'):
  identities=g.security_id.dropna().unique()
  if len(identities)==1:
   currencies=g.currency.dropna().unique();mapping[ticker]=(identities[0],currencies[0] if len(currencies)==1 else '')
 rows=[]
 for index,r in p.iterrows():
  base={'ticker':r.ticker,'dimension':r.dimension,'filing_date':r.date,'reportperiod':r.reportperiod,'fiscalperiod':r.fiscalperiod,'decision_at':clock.isoformat(),'available_at':None,'security_id':None,'currency':None,'currency_status':'metadata_snapshot_not_historical_currency_proof','entity_scope':'native_reported_entity_no_cross_class_bridge','interface_version':VERSION}
  reason=''
  if r.ticker not in mapping:reason='ambiguous_or_unmatched_native_identity'
  else:base['security_id'],base['currency']=mapping[r.ticker]
  if not reason and not base['currency']:reason='missing_currency'
  if not reason and r.dimension not in ('ARY','ARQ','ART'):reason='MR_or_unknown_dimension_not_historical_PIT'
  if not reason and dup.loc[index]:reason='duplicate_source_primary_key'
  if not reason and not re.fullmatch(r'\d{4}-(FY|Q[1-4])',str(r.fiscalperiod)):reason='invalid_fiscalperiod'
  if not reason and r.dimension=='ARY' and not str(r.fiscalperiod).endswith('-FY'):reason='annual_non_FY_period'
  if not reason and r.dimension in ('ARQ','ART') and not re.fullmatch(r'\d{4}-Q[1-4]',str(r.fiscalperiod)):reason='quarterly_observation_non_Q_period'
  # Availability and validity are separate: a public invalid latest vintage must block fallback.
  timing_reason=''
  if r.dimension in ('ARY','ARQ','ART'):
   if any(not isinstance(r[c],str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',r[c]) for c in ['date','reportperiod']):timing_reason='invalid_date_token'
   else:
    try:
     d=pd.Timestamp(r.date);end=pd.Timestamp(r.reportperiod)
     if d<end:timing_reason='filing_before_period_end'
     else:
      at=available_after(pd.Series([r.date]),sessions).iloc[0]
      if pd.isna(at):timing_reason='availability_outside_calendar'
      else:
       base['available_at']=at.isoformat()
       if at>clock:timing_reason='not_yet_available'
    except (ValueError,TypeError):timing_reason='invalid_calendar_date'
  reason=reason or timing_reason
  for card in field_cards:
   field=card['field'];raw=r.get(field,None);v,numeric_reason=decimal_value(raw);why=reason or numeric_reason
   record={**base,'field':field,'source_value':None if raw is None else str(raw),'value':str(v) if v is not None else None,'unit':card['unit'],'status':why or 'valid_native_fact','qualifiers':[]}
   if not why and 'value of 0 is used' in card['description'] and v==0:record['qualifiers'].append('zero_may_be_vendor_imputed_not_reported_zero')
   if not why and field in ['sharefactor','fxusd'] and v<=0:record['status']='nonpositive_unit_or_fx_factor'
   if not why and field in ['sharesbas','shareswa','assets'] and v<0:record['status']='negative_stock_or_share_quantity'
   # Selected fact overlay is asset-specific. It is never extended to other financial fields.
   if not why and asset_overlay and field=='assets' and r.ticker==asset_overlay['ticker'] and r.reportperiod==asset_overlay['reportperiod']:
    notice=pd.Timestamp(asset_overlay['nonreliance_at_utc']);corrected=available_after(pd.Series([asset_overlay['corrected_10K_acceptance_utc'][:10]]),sessions).iloc[0]
    if clock<notice:
     record['value']=str(asset_overlay['original_assets']);record['qualifiers'].append('primary_original_assets_overlay')
    elif pd.isna(corrected) or clock<corrected:record['status']='known_dependent_asset_nonreliance'
    else:
     record['value']=str(asset_overlay['corrected_assets']);record['available_at']=corrected.isoformat();record['filing_date']=asset_overlay['corrected_10K_acceptance_utc'][:10];record['status']='valid_native_fact';record['qualifiers'].append('primary_corrected_assets_overlay')
   if record['status']=='valid_native_fact' and not notices.empty:
    relevant=notices.loc[notices.permaticker.astype(str).eq(str(base['security_id']).split(':')[-1])]
    for n in relevant.itertuples():
     notice_at=available_after(pd.Series([str(n.filing_date)]),sessions).iloc[0]
     if pd.notna(notice_at) and notice_at<=clock and pd.Timestamp(record['filing_date'])<pd.Timestamp(n.filing_date):record['status']='dependent_nonreliance_scope_review';break
   if record['status']!='valid_native_fact':record['value']=None
   rows.append(record)
 return rows

def normalize_holdings(row,*,public_at=None,amendment_contract=None,decision_at=None):
 """Native units can be described now; PIT cannot be invented from quarter end."""
 out={'reportperiod':row['date'],'ticker':row['ticker'],'securitytype':row.get('securitytype'),'source_units':str(row.get('units','')),'source_value':str(row.get('value','')),'units':None,'value_usd':None,'status':'missing_public_date_and_revision_vintage_contract'}
 if public_at is None or not amendment_contract or decision_at is None:return out
 public=pd.Timestamp(public_at);clock=pd.Timestamp(decision_at)
 if public.tzinfo is None or clock.tzinfo is None:raise ValueError('holdings clocks need timezone')
 if public>clock:out['status']='not_yet_public';return out
 if row.get('securitytype')!='SHR':out['status']='not_common_share_units';return out
 u,ur=decimal_value(row.get('units'));v,vr=decimal_value(row.get('value'))
 if ur or vr or u<0 or v<0:out['status']=ur or vr or 'negative_holdings';return out
 out.update(units=str(u*1000),value_usd=str(v*1000000),status='typed_units_only_external_PIT_contract_required')
 return out

def select_vintages(records):
 """Latest available filing per native fact-period; never latest nonmissing value.

 Called after normalize_facts with one explicit decision clock. Rejected/latest
 source facts remain rejected rather than falling back to an older valid value.
 """
 clocks={r['decision_at'] for r in records}
 if len(clocks)>1:raise ValueError('one decision clock required')
 groups={}
 for r in records:
  if r['available_at'] is None or pd.Timestamp(r['available_at'])>pd.Timestamp(r['decision_at']):continue
  key=(r['security_id'],r['ticker'],r['dimension'],r['reportperiod'],r['field'])
  groups.setdefault(key,[]).append(r)
 output=[]
 for group in groups.values():
  latest=max(r['filing_date'] for r in group);selected=[r for r in group if r['filing_date']==latest]
  if len(selected)!=1:
   r=selected[0].copy();r.update(value=None,status='ambiguous_latest_vintage',quarantine_reasons=sorted({x['status'] for x in selected}));output.append(r)
  else:output.append(selected[0])
 return output


def validate_history(rows,dimension,required_periods):
 """Purpose explicitly supplies number of independent reports; no partial TTM."""
 if not isinstance(required_periods,int) or required_periods<1:raise ValueError("positive report count required")
 if len(rows)!=required_periods:return False,"wrong_number_of_fiscal_periods"
 return consecutive_periods(rows,dimension)
