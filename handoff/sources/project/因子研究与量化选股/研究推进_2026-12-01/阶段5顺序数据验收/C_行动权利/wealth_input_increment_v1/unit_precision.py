"""Fixed-snapshot unit diagnostics. No future PRICE anchor or price fill.

Products are the provider's REPORTED split/stock-dividend ratios, not unlimited
precision legal ratios. Quote intervals use the last visible decimal digit after
float projection, conservatively +/-one digit, not a vendor-certified tick.
"""
from decimal import Decimal
from bisect import bisect_right
from datetime import date
import math
import numpy as np
import pandas as pd
import pyarrow.parquet as pq


def quantum(value):
    d=Decimal(str(value))
    return Decimal(1).scaleb(d.as_tuple().exponent)


def quote_interval(raw,adjusted):
    raw=Decimal(str(raw));adjusted=Decimal(str(adjusted))
    if not raw.is_finite() or not adjusted.is_finite() or raw<=0 or adjusted<=0:
        raise ValueError('INVALID_UNIT_QUOTE')
    qr,qa=quantum(raw),quantum(adjusted)
    if adjusted<=qa:raise ValueError('INSUFFICIENT_VISIBLE_QUOTE_PRECISION')
    return (max(Decimal(0),raw-qr)/(adjusted+qa),(raw+qr)/(adjusted-qa))


class UnitResolver:
    def __init__(self,actions,boundary,metadata,store,snapshot):
        self.snapshot=snapshot;self.store=store;self.reads=[];self.cache={}
        self.price_asof=pd.read_csv(store/'security_index.csv',usecols=['source_max_date']).source_max_date.max()
        self.barriers={}
        for key,g in actions.loc[actions.permaticker.notna() & actions.action.isin(['spacmerger','spacunitseparation','mergerto','acquisitionby','bankruptcyliquidation'])].groupby('permaticker',sort=False):
            self.barriers[int(key)]=g[['date','action']].to_dict('records')
        self.meta={}
        for key,g in metadata.loc[metadata.table.eq('stocks')].groupby('permaticker',sort=False):
            if str(key).isdigit():self.meta[int(key)]=g.iloc[0].to_dict()
        self.events={}
        for key,g in actions.loc[actions.permaticker.notna() & actions.action.isin(['split','adrratiosplit'])].groupby('permaticker',sort=False):
            self.events[int(key)]=g[['date','action','value']].to_dict('records')
        self.quotes={}
        for key,g in boundary.groupby('permaticker',sort=False):
            g=g.sort_values('date')
            self.quotes[int(key)]=(g.date.astype(str).tolist(),g.close.to_numpy(),g.closeunadj.to_numpy())

    def exact(self,pid,day):
        k=(pid,day)
        if k in self.cache:return self.cache[k]
        path=self.store/f'bucket_{pid%64:02d}.parquet'
        t=pq.read_table(path,columns=['date','close','closeunadj','source_row_id'],
             filters=[('permaticker','=',pid),('date','=',date.fromisoformat(day))])
        self.reads.append({'path':str(path),'permaticker':pid,'date':day,'matched':len(t)})
        q=None if len(t)!=1 else t.to_pylist()[0]
        if q:q['date']=str(q['date'])
        self.cache[k]=q
        return q

    def product(self,pid,day,include_adr=False):
        rows=[x for x in self.events.get(pid,[]) if day<x['date']<=self.price_asof and (x['action']=='split' or include_adr)]
        f=Decimal(1)
        for x in rows:
            v=Decimal(str(x['value']))
            if not v.is_finite() or v<=0:raise ValueError('INVALID_REPORTED_SHARE_RATIO')
            f*=v
        return f,rows

    def resolve(self,pid,day):
        key=(pid,day,'basis')
        if key in self.cache:return self.cache[key]
        standard,rows=self.product(pid,day);combined,allrows=self.product(pid,day,True)
        dates,close,raw=self.quotes.get(pid,([],[],[]));i=bisect_right(dates,day)-1
        quote=None if i<0 else {'date':dates[i],'close':close[i],'closeunadj':raw[i]}
        if quote is None:
            quote=self.exact(pid,day)
            # After-event quote levels never become an event/exit valuation.
            # Only the ratio is used, with all intervening unit events carried.
            if quote is None and dates:
                j=bisect_right(dates,day)
                if j<len(dates):quote={'date':dates[j],'close':close[j],'closeunadj':raw[j]}
        result={'native_id':pid,'event_date':day,'standard_product':str(standard),'split_events':rows,
            'combined_product':str(combined),'adr_events':[r for r in allrows if r['action']=='adrratiosplit'],
            'economic_precision':'reported action ratios only; not certified underlying legal fraction',
            'snapshot_id':self.snapshot,'price_snapshot_asof':self.price_asof,'ex_post_only':True,
            'excluded_post_price_snapshot_events_json':str([x for x in self.events.get(pid,[]) if x['date']>self.price_asof]),'factor_low':None,'factor_high':None,'factor':None}
        if quote:
            qday=quote['date']
            result['unit_basis_after_event']=qday>day
            result['intervening_unit_events_json']=str([x for x in self.events.get(pid,[]) if min(day,qday)<x['date']<=max(day,qday)])
            barriers=[x for x in self.barriers.get(pid,[]) if day<x['date']<=qday]
            adr_interval=[x for x in self.events.get(pid,[]) if day<x['date']<=qday and x['action']=='adrratiosplit']
            std_pairs={(x['date'],Decimal(x['value'])) for x in self.events.get(pid,[]) if x['action']=='split'}
            unresolved_adr=[x for x in adr_interval if (x['date'],Decimal(x['value'])) not in std_pairs]
            if qday>day and unresolved_adr:
                result.update(status='WAIT_POST_ANCHOR_ADR_UNIT_MAPPING',quote_date=qday,unit_barriers_json=str(unresolved_adr))
                self.cache[key]=result;return result
            if qday>day and (barriers or self.meta.get(pid,{}).get('currency')!='USD'):
                result.update(status='WAIT_POST_EVENT_UNIT_CHAIN_OR_CURRENCY',quote_date=qday,unit_barriers_json=str(barriers))
                self.cache[key]=result;return result
            low,high=quote_interval(quote['closeunadj'],quote['close'])
            qp,qrows=self.product(pid,qday);qa,qarows=self.product(pid,qday,True)
            # If quote predates a split, validate its basis then carry only the
            # explicitly reported ratio change, never a later price, to event units.
            if low<=qp<=high:
                factor=standard;transform=qp/standard
                status='STANDARD_REPORTED_PRODUCT_QUOTE_INTERVAL_SUPPORTED'
            elif low<=qa<=high:
                factor=combined;transform=qa/combined
                status='STANDARD_PLUS_ADR_REPORTED_PRODUCT_QUOTE_INTERVAL_SUPPORTED'
            else:
                result.update(status='WAIT_ACTION_PRODUCT_QUOTE_CONFLICT',quote_date=qday,
                    quote_implied=float(Decimal(str(quote['closeunadj']))/Decimal(str(quote['close']))),
                    quote_factor_low=float(low),quote_factor_high=float(high))
                self.cache[key]=result;return result
            result.update(status=status,factor=float(factor),reported_factor=str(factor),quote_date=qday,
                quote_close=float(quote['close']),quote_closeunadj=float(quote['closeunadj']),
                quote_implied=float(Decimal(str(quote['closeunadj']))/Decimal(str(quote['close']))),
                factor_low=float(low/transform),factor_high=float(high/transform),
                precision_method='conservative visible-digit quote interval; NOT certified provider rounding/tick',
                no_future_valuation_price_fill=True,unit_anchor_temporal_role=('AFTER_EVENT_UNIT_RATIO_ONLY' if qday>day else 'ON_OR_BEFORE_EVENT_UNIT_RATIO'),anchor_identity='same source native class ID and snapshot',valuation_price_not_taken_from_anchor=True)
        else:
            meta=self.meta.get(pid,{})
            if meta.get('category')=='Domestic Common Stock' and meta.get('currency')=='USD' and not result['adr_events']:
                result.update(status='CONDITIONAL_REPORTED_PRODUCT_ONLY_NO_PRE_EVENT_QUOTE',factor=float(standard),reported_factor=str(standard),
                    no_future_price_anchor=True,precision_method='quote precision unestablished; reported standard action product under source-completeness assumption')
            else:result.update(status='WAIT_RECEIVER_UNIT_QUOTE_OR_LISTING_UNIT_EVIDENCE')
        self.cache[key]=result;return result
