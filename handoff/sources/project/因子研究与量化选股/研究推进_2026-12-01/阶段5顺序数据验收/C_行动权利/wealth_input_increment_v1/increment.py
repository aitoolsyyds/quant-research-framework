"""Full-plan data QA only. Explicit SQL column allowlist prevents score/outcome reads."""
from pathlib import Path
from datetime import datetime,timezone
from bisect import bisect_left,bisect_right
from collections import Counter
from hashlib import sha256
import sqlite3,json,sys,math
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from unit_precision import UnitResolver
from action_dispositions import IDENTITY,BUYER_RELATION,UNIT_EVIDENCE
HERE=Path(__file__).resolve().parent
WORK=HERE/'post_event_units_v2'
WORK.mkdir(exist_ok=True)
ROOT=next(p for p in HERE.parents if (p/'总体规划与验收标准.md').exists())
BOARD=ROOT/'因子研究与量化选股';BASE=HERE.parent
REVIEW=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01';SOURCE=REVIEW/'rights_support_v1'
RUN=BOARD/'研究推进_2026-12-01/C_程序规则/implementation_v2/runs/first_pair_native_2010_2025_v1'
STORE=BOARD/'研究推进_2026-12-01/B_数据适配/full_daily_v1/store'
SNAPSHOT='sharadar-full-history-2026-12-01-fixed-snapshot'
PLAN_COLS=['period_id','security_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at']
COMPONENT_TYPES={'acquisitioncash','acquisitionstock','spinoff'}
NON_DISTRIBUTION=IDENTITY|BUYER_RELATION|UNIT_EVIDENCE|{'spunofffrom'}
VENUE_EXIT={'delisted','regulatorydelisting','voluntarydelisting'}

def dump(name,value):
    text=json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False,default=lambda v:v.item() if isinstance(v,np.generic) else str(v))+'\n'
    p=WORK/name;p.parent.mkdir(exist_ok=True,parents=True);temp=p.with_suffix(p.suffix+'.tmp');temp.write_text(text);temp.replace(p)

def bind(p):
    return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha256(p.read_bytes()).hexdigest()}

def connect():
    c=sqlite3.connect('file:'+str(RUN/'staging.sqlite')+'?mode=ro',uri=True)
    allowed={'plans':set(PLAN_COLS),'quotes':{'permaticker','date','open','zero_volume'}}
    def auth(action,arg1,arg2,db,trigger):
        if action==sqlite3.SQLITE_READ and (arg1 not in allowed or (arg2 and arg2 not in allowed[arg1])):return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK
    c.set_authorizer(auth)
    try:c.execute('select score from scores limit 1').fetchone()
    except sqlite3.DatabaseError:pass
    else:raise AssertionError('score read was not denied')
    return c


def read_actions():
    a=pd.read_parquet(SOURCE/'actions_native_inputs_units_v2.parquet');a['source_record_ordinal']=np.arange(len(a),dtype='int64')
    for field in ['permaticker','contra_permaticker']:
        native=pd.to_numeric(a[field],errors='raise').dropna()
        assert (np.isfinite(native) & native.gt(0) & native.eq(np.floor(native))).all(),field
    a['native_id']=pd.to_numeric(a.permaticker,errors='raise')
    a['number']=pd.to_numeric(a.value,errors='coerce')
    groups={}
    for key,g in a.loc[a.native_id.notna()].groupby('native_id',sort=False):
        g=g.sort_values(['date','source_record_ordinal'],kind='stable')
        records=g.to_dict('records');groups[int(key)]=([r['date'] for r in records],records)
    return a,groups


def interval(groups,pid,start,end):
    dates,rows=groups.get(pid,([],[]))
    return rows[bisect_left(dates,start):bisect_right(dates,end)]


def prepare_components(a,groups,c):
    targets={int(x[0].split(':')[1]) for x in c.execute('select distinct security_id from plans')}
    meta_path=BOARD/'研究数据/Sharadar全历史_2026-12-01/clean/tickers.parquet'
    metadata=pd.read_parquet(meta_path)
    boundary=pq.read_table(REVIEW/'derived/prices_boundaries_native.parquet',columns=['permaticker','date','close','closeunadj']).to_pandas()
    resolver=UnitResolver(a,boundary,metadata,STORE,SNAPSHOT)
    rows=a.loc[a.native_id.isin(targets) & a.action.isin(COMPONENT_TYPES) & a.date.between('2010-02-01','2026-07-01')]
    records=[]
    for r in rows.to_dict('records'):
        pid=int(r['permaticker']);contra=r['contra_permaticker'];recv=None if pd.isna(contra) else int(contra)
        z={'source_record_ordinal':r['source_record_ordinal'],'native_id':pid,'security_id':'SHARADAR:'+str(pid),
            'date':r['date'],'action':r['action'],'source_value':r['value'],'source_unit_mode':r['source_unit_mode'],
            'receiver_native_id':recv,'component_quantity':None,'quantity_low':None,'quantity_high':None,'basis_quality':'WAIT_SCOPE'}
        try:
            value=float(r['value'])
            if not math.isfinite(value) or value<0:raise ValueError('INVALID_NOMINAL_COMPONENT')
            t=resolver.resolve(pid,r['date']);z['target_basis_status']=t['status'];z['target_factor']=t['factor']
            if t['factor'] is None:raise ValueError('TARGET_'+t['status'])
            if r['action']=='acquisitioncash':
                z.update(component_quantity=value/t['factor'],component_unit='USD_PER_SNAPSHOT_TARGET_SHARE')
                if t['factor_low'] and t['factor_high']:
                    z.update(quantity_low=value/t['factor_high'],quantity_high=value/t['factor_low'])
            else:
                if recv is None:
                    hits=metadata.loc[metadata.ticker.eq(r['contraticker']) & metadata.table.eq('stocks')]
                    ids=hits.permaticker.unique()
                    if len(ids)!=1:raise ValueError('RECEIVER_NOT_UNAMBIGUOUS_IN_ALL_SOURCE_STOCK_METADATA')
                    recv=int(ids[0]);z['receiver_native_id']=recv;z['mapping_rule']='EXACT_UNIQUE_SOURCE_STOCK_TICKER_NOT_ALIAS'
                if recv==pid:raise ValueError('RECEIVER_EQUALS_TARGET_RIGHTS_CONTINUITY_REVIEW')
                u=resolver.resolve(recv,r['date']);z['receiver_basis_status']=u['status'];z['receiver_factor']=u['factor']
                z['receiver_category']=resolver.meta.get(recv,{}).get('category','MISSING_STOCK_METADATA')
                if u['factor'] is None:raise ValueError('RECEIVER_'+u['status'])
                z.update(component_quantity=value*u['factor']/t['factor'],component_unit='SNAPSHOT_RECEIVER_SHARES_PER_SNAPSHOT_TARGET_SHARE')
                if all(v is not None and v>0 for v in [t['factor_low'],t['factor_high'],u['factor_low'],u['factor_high']]):
                    z.update(quantity_low=value*u['factor_low']/t['factor_high'],quantity_high=value*u['factor_high']/t['factor_low'])
            z['basis_quality']='CONDITIONAL_REPORTED_PRODUCT_ONLY' if 'PRODUCT_ONLY' in t['status'] or ('u' in locals() and r['action']!='acquisitioncash' and 'PRODUCT_ONLY' in u['status']) else 'ACTION_PRODUCT_QUOTE_PRECISION_SUPPORTED'
            z['status']='PASS_COMPONENT_DATA_ONLY';z['reason']='TOTAL_RIGHTS_AND_HOLDER_ROUTE_NOT_CERTIFIED_BY_UNIT_CONVERSION'
        except (ValueError,ArithmeticError) as e:z.update(status='WAIT_SCOPE',reason=str(e))
        # Float projection is a practical reported-basis estimate, not 30-digit economic precision.
        for k in ['component_quantity','quantity_low','quantity_high']:
            if z.get(k) is not None:z[k]=float(format(z[k],'.14g'))
        records.append(z)
    data=pd.DataFrame(records);data['receiver_native_id']=data.receiver_native_id.astype('Int64')
    data.to_parquet(WORK/'components.parquet',index=False)
    evidence=[]
    for key,v in resolver.cache.items():
        if len(key)!=3:continue
        x=dict(v)
        x['split_events_json']=json.dumps(x.pop('split_events',[]),ensure_ascii=False)
        x['adr_events_json']=json.dumps(x.pop('adr_events',[]),ensure_ascii=False)
        evidence.append(x)
    pd.DataFrame(evidence).to_parquet(WORK/'unit_evidence.parquet',index=False)
    old=pd.read_parquet(BASE/'data/component_repair_queue.parquet')
    repaired=old[['source_record_ordinal','security_id','date','action','missing_reason']].merge(data,on=['source_record_ordinal','security_id','date','action'],how='left',validate='one_to_one')
    assert len(repaired)==68 and repaired.status.notna().all()
    repaired.to_parquet(WORK/'original_68_repair_dispositions.parquet',index=False)
    oldpass=pd.read_parquet(BASE/'data/converted_cash_stock_components.parquet')
    precision=oldpass.loc[oldpass.component_status.eq('PASS_COMPONENT_UNIT_CONVERSION_ONLY'),['source_record_ordinal','component_value','target_factor','receiver_factor']].merge(data,on='source_record_ordinal',validate='one_to_one',suffixes=('_old','_new'))
    precision.to_parquet(WORK/'prior_2060_precision_comparison.parquet',index=False)
    dump('component_prepare.json',{'status':'COMPLETE_COMPONENT_PREPARATION','component_rows':len(data),
        'by_action_status':data.groupby(['action','status','basis_quality']).size().rename('rows').reset_index().to_dict('records'),
        'original68_status':repaired.groupby(['status','basis_quality']).size().rename('rows').reset_index().to_dict('records'),
        'original68_remaining_reasons':repaired.loc[repaired.status.eq('WAIT_SCOPE'),'reason'].value_counts().to_dict(),
        'prior2060_status':precision.groupby('status').size().to_dict(),'point_reads':resolver.reads,
        'metadata':bind(meta_path),'store_manifest':bind(STORE/'manifest.json'),
        'unit_policy':'reported products, visible-digit quote precision diagnostics; product-only units explicit conditional, no future price anchors',
        'artifacts':[bind(WORK/n) for n in ['components.parquet','unit_evidence.parquet','original_68_repair_dispositions.parquet','prior_2060_precision_comparison.parquet']]})
    return data


def load_components(a,groups,c):
    if (WORK/'component_prepare.json').exists():
        info=json.loads((WORK/'component_prepare.json').read_text())
        for ref in info['artifacts']:
            assert bind(Path(ref['path']))==ref
        return pd.read_parquet(WORK/'components.parquet')
    return prepare_components(a,groups,c)


def run():
    c=connect();a,groups=read_actions();components=load_components(a,groups,c)
    comp=components.set_index('source_record_ordinal').to_dict('index')
    exceptions=json.loads((REVIEW/'derived/rights_dependent_use_exceptions.json').read_text())
    ex={}
    for r in exceptions:ex.setdefault(int(r['security_id'].split(':')[1]),[]).append(r['event_date'])
    verified={int(r['security_id'].split(':')[1]):r for r in json.loads((SOURCE/'rights_units_v1.json').read_text()) if r['right_components']['type']=='cash_right'}
    progress_path=WORK/'progress.json'
    progress=json.loads(progress_path.read_text()) if progress_path.exists() else {'status':'RUNNING_DATA_QA','months':{}}
    periods=[x[0] for x in c.execute('select distinct period_id from plans order by period_id')]
    source_hash=sha256((SOURCE/'actions_native_inputs_units_v2.parquet').read_bytes()).hexdigest()
    for period in periods:
        if period in progress['months']:
            for ref in progress['months'][period]['files']:assert bind(Path(ref['path']))==ref
            continue
        query='''select p.period_id,p.security_id,p.horizon_id,p.signal_available_at,p.expected_entry_at,p.expected_exit_at,
            e.open as entry_open,e.zero_volume as entry_zero_volume,x.open as exit_open,x.zero_volume as exit_zero_volume
            from plans p left join quotes e on e.permaticker=cast(substr(p.security_id,10) as integer) and e.date=substr(p.expected_entry_at,1,10)
            left join quotes x on x.permaticker=cast(substr(p.security_id,10) as integer) and x.date=substr(p.expected_exit_at,1,10)
            where p.period_id=? order by p.security_id,p.horizon_id'''
        frame=pd.read_sql_query(query,c,params=[period])
        assert not frame.duplicated(['period_id','security_id','horizon_id']).any()
        for col in ['signal_available_at','expected_entry_at','expected_exit_at']:frame[col+'_parsed']=pd.to_datetime(frame[col],utc=True,errors='raise')
        assert frame.signal_available_at_parsed.lt(frame.expected_entry_at_parsed).all() and frame.expected_exit_at_parsed.gt(frame.expected_entry_at_parsed).all()
        output=[];links=[];recipient=[]
        for w in frame.to_dict('records'):
            pid=int(w['security_id'].split(':')[1]);start=w['expected_entry_at'][:10];end=w['expected_exit_at'][:10]
            rows=interval(groups,pid,start,end)
            bad=[];unknown=[];component_ids=[];dividend_n=0;venue=0
            for r in rows:
                action=r['action'];ord_=r['source_record_ordinal']
                links.append({'security_id':w['security_id'],'horizon_id':w['horizon_id'],'source_record_ordinal':ord_})
                if action=='dividend':
                    if r['date']==start:continue  # ex-date entry-open holder has no prior entitlement
                    dividend_n+=1
                    if not math.isfinite(r['number']) or r['number']<0:bad.append('INVALID_SNAPSHOT_DIVIDEND')
                elif action in NON_DISTRIBUTION:pass
                elif action in VENUE_EXIT:venue+=1
                else:unknown.append(action)
                if ord_ in comp:
                    component_ids.append(ord_);p=comp[ord_]
                    if p['status']!='PASS_COMPONENT_DATA_ONLY':bad.append('UNIT_COMPONENT:'+p['reason'])
                    recv=p.get('receiver_native_id')
                    if pd.notna(recv) and action!='acquisitioncash':
                        recv=int(recv);events=interval(groups,recv,r['date'],end)
                        dividends=[q for q in events if q['action']=='dividend' and q['date']>r['date']]
                        other=[q for q in events if q['action'] not in NON_DISTRIBUTION|{'dividend'}]
                        mark=c.execute('select open,zero_volume from quotes where permaticker=? and date=?',(recv,end)).fetchone()
                        known=any(r['date']<=day<=end for day in ex.get(recv,[]))
                        recipient.append({'security_id':w['security_id'],'horizon_id':w['horizon_id'],'source_record_ordinal':ord_,
                            'receiver_native_id':recv,'fixed_exit_date':end,'receiver_exit_open':None if mark is None else mark[0],
                            'receiver_exit_zero_volume':None if mark is None else bool(mark[1]),
                            'receiver_mark_status':'MISSING_EXACT_RECEIVER_EXIT_QUOTE' if mark is None else 'EXACT_QUOTED_MARK_COMPONENT_ONLY',
                            'receiver_dividend_rows':len(dividends),'receiver_dividend_invalid_rows':sum(not math.isfinite(q['number']) or q['number']<0 for q in dividends),
                            'receiver_eventday_dividend_rows':sum(q['action']=='dividend' and q['date']==r['date'] for q in events),
                            'receiver_subsequent_rights_rows':len(other),'receiver_subsequent_actions':';'.join(sorted({q['action'] for q in other})),
                            'receiver_known_unresolved_right':known,'receiver_source_ordinals':','.join(str(q['source_record_ordinal']) for q in events),
                            'interval_semantics':'screen (source action date, original fixed exit]; receipt timing not inferred',
                            'full_wealth_released':False})
            known=any(start<=day<=end for day in ex.get(pid,[]))
            entry_ok=pd.notna(w['entry_open']) and w['entry_open']>0
            exit_ok=pd.notna(w['exit_open']) and w['exit_open']>0
            if known:bad.append('KNOWN_UNRESOLVED_RIGHT_INCLUSIVE')
            if not entry_ok:bad.append('MISSING_EXACT_ENTRY_QUOTE')
            r=verified.get(pid);verified_cash=False
            if r and start<r['economic_event_date']<=end:
                allowed={'acquisitionby','acquisitioncash','acquisitioncashusd'}
                verified_cash=not (set(unknown)-allowed) and not bad
            if bad:wealth='WAIT_DATA_OR_KNOWN_RIGHT'
            elif unknown:
                wealth='PASS_REVIEWED_CASH_RIGHT_INPUT_ONLY' if verified_cash else 'RECORDED_COMPONENTS_ONLY_TOTAL_RIGHTS_UNPROVEN'
            elif exit_ok:wealth='PASS_QUOTED_NATIVE_WEALTH_INPUT_CONDITIONAL' if venue else 'PASS_SAME_SNAPSHOT_QUOTED_WEALTH_INPUT'
            else:wealth='WAIT_EXACT_EXIT_OR_VERIFIED_SUCCESSOR_RIGHT'
            ready=sum(comp[i]['status']=='PASS_COMPONENT_DATA_ONLY' for i in component_ids)
            item={k:w[k] for k in PLAN_COLS}
            item.update(entry_date=start,exit_date=end,entry_quote_valid=entry_ok,exit_native_quote_valid=exit_ok,
                entry_zero_volume=None if pd.isna(w['entry_zero_volume']) else bool(w['entry_zero_volume']),
                exit_zero_volume=None if pd.isna(w['exit_zero_volume']) else bool(w['exit_zero_volume']),
                action_rows=len(rows),dividend_rows_held=dividend_n,venue_exit_metadata_rows=venue,
                economic_action_types=';'.join(sorted(set(unknown))),component_rows=len(component_ids),converted_component_rows=ready,
                conditional_product_only_components=sum(comp[i]['basis_quality']=='CONDITIONAL_REPORTED_PRODUCT_ONLY' for i in component_ids),
                known_unresolved_right=known,wealth_input_status=wealth,blocking_reasons=';'.join(sorted(set(bad))),
                source_action_ordinals=','.join(str(q['source_record_ordinal']) for q in rows),
                quote_use_status='PASS_EXACT_ENTRY_AND_NATIVE_EXIT' if entry_ok and exit_ok else 'PARTIAL_ENDPOINT_QUOTES',
                snapshot_id=SNAPSHOT,formal_return_label_generated=False)
            output.append(item)
        dest=WORK/'months'/period;dest.mkdir(parents=True,exist_ok=True)
        paths=[]
        for name,data,cols in [('window_qa',output,None),('action_links',links,['security_id','horizon_id','source_record_ordinal']),('receiver_qa',recipient,['security_id','horizon_id','source_record_ordinal','receiver_native_id','fixed_exit_date','receiver_mark_status'])]:
            d=pd.DataFrame(data) if data else pd.DataFrame(columns=cols)
            for col in d.columns:
                if col.endswith('zero_volume'):d[col]=d[col].astype('boolean')
            path=dest/(name+'.parquet');tmp=dest/(name+'.tmp.parquet');d.to_parquet(tmp,index=False)
            back=pd.read_parquet(tmp)
            pd.testing.assert_frame_equal(back,d)
            tmp.replace(path);paths.append(bind(path))
        progress['months'][period]={'plan_rows':len(frame),'action_links':len(links),'receiver_windows':len(recipient),
            'wealth_input_status_counts':dict(Counter(q['wealth_input_status'] for q in output)),
            'quote_use_status_counts':dict(Counter(q['quote_use_status'] for q in output)),
            'files':paths,'completed_at_utc':datetime.now(timezone.utc).isoformat()}
        progress.update(status='RUNNING_DATA_QA',source_actions_sha256=source_hash,completed_months=len(progress['months']),completed_plan_rows=sum(x['plan_rows'] for x in progress['months'].values()))
        dump('progress.json',progress)
        if len(progress['months'])%12==0:print(period,progress['completed_months'],progress['completed_plan_rows'],flush=True)
    assert progress['completed_plan_rows']==1469646 and len(progress['months'])==192
    progress['status']='COMPLETE_FULL_PLAN_DATA_QA_NOT_LABELS';dump('progress.json',progress)
    c.close()
    print(progress['status'],progress['completed_plan_rows'],flush=True)

if __name__=='__main__':run()
