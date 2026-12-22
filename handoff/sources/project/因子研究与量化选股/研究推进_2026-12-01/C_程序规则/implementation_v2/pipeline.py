"""Stream versioned sources to disk, build wealth per security, evaluate complete monthly cross-sections."""
from pathlib import Path
from decimal import Decimal
import argparse,hashlib,json,sqlite3,traceback,re
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from kernels import PLAN_COLUMNS,WEALTH_COLUMNS,SCORE_COLUMNS,LABEL_COLUMNS,build_labels_from_wealth,evaluate_arithmetic,form_groups
from wealth_guard import safe_wealth as _safe_wealth,unit_contract,UNIT,validate_month_keys,score_features
from legacy_kernels import SIMPLE_METADATA

HERE=Path(__file__).resolve().parent
COLUMNS={'plans':PLAN_COLUMNS,'scores':SCORE_COLUMNS+['signal_available_at'],'eligibility':['period_id','security_id','eligible','eligibility_reason'],
         'quotes':['permaticker','date','open','zero_volume'],'actions':['permaticker','date','action','value_numeric','source_unit_mode','economic_role','allowed_route','official_unittype']}

def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def code_bundle_hash():
    return hashlib.sha256(json.dumps({name:digest(HERE/name) for name in ['pipeline.py','kernels.py','wealth_guard.py','legacy_kernels.py']},sort_keys=True).encode()).hexdigest()

def dump(path,value):
    def clean(v):
        if isinstance(v,dict):return {str(k):clean(x) for k,x in v.items()}
        if isinstance(v,list):return [clean(x) for x in v]
        if isinstance(v,np.generic):v=v.item()
        if isinstance(v,float) and not np.isfinite(v):return None
        return v
    Path(path).write_text(json.dumps(clean(value),ensure_ascii=False,indent=2,allow_nan=False)+'\n')

def small(ref):
    p=Path(ref['path'])
    if not p.is_absolute() or p.stat().st_size>2_000_000 or digest(p)!=ref['sha256']:raise ValueError('small reference mismatch')
    return json.loads(p.read_text()) if p.suffix=='.json' else pd.read_csv(p)

def check_source(ref):
    p=Path(ref['path'])
    if not p.is_absolute() or p.stat().st_size!=ref['bytes']:raise ValueError('source path/size mismatch')
    if 'receipt' in ref:
        receipt=small(ref['receipt'])
        entries=receipt.get('artifacts',[])+receipt.get('bindings',[])+receipt.get('references',[])
        entry=next((e for e in entries if e['path']==str(p)),None)
        if not entry or entry['sha256']!=ref['sha256'] or entry['bytes']!=ref['bytes']:raise ValueError('inherited source digest not in bound receipt')
        verification='inherited_digest_small_receipt_size_footer_and_consumed_partition'
    else:
        if p.stat().st_size>2_000_000:raise ValueError('large input needs inherited receipt; no dataset size cap')
        if digest(p)!=ref['sha256']:raise ValueError('small source mismatch')
        verification='small_source_byte_hash'
    info={'path':str(p),'bytes':p.stat().st_size,'declared_sha256':ref['sha256'],'verification':verification}
    if p.suffix=='.parquet':
        f=pq.ParquetFile(p);info.update(rows=f.metadata.num_rows,row_groups=f.num_row_groups,schema=str(f.schema_arrow))
        if ref.get('rows',info['rows'])!=info['rows']:raise ValueError('source footer row mismatch')
    return info

def filtered_batches(ref,role,scope,chunk_rows):
    path=Path(ref['path']);alias={'score_month':'period_id'} if role=='eligibility' else {}
    if path.suffix=='.parquet':
        data=ds.dataset(path,format='parquet');names=data.schema.names
        needed=[next((k for k,v in alias.items() if v==c and k in names),c) for c in COLUMNS[role]]
        expression=None
        if role in ['plans','scores','eligibility']:
            col='score_month' if role=='eligibility' and 'score_month' in names else 'period_id'
            vals=[int(m) for m in scope['months']] if col=='score_month' else scope['months']
            expression=ds.field(col).isin(vals)
        if scope.get('security_ids'):
            col='permaticker' if role in ['quotes','actions'] else 'security_id'
            ids=[int(x.split(':')[-1]) for x in scope['security_ids']] if col=='permaticker' else scope['security_ids']
            cond=ds.field(col).isin(ids);expression=cond if expression is None else expression&cond
        batches=(b.to_pandas() for b in data.scanner(columns=needed,filter=expression,batch_size=chunk_rows).to_batches())
    elif path.suffix=='.csv':
        names=pd.read_csv(path,nrows=0).columns.tolist();needed=COLUMNS[role]
        batches=pd.read_csv(path,chunksize=chunk_rows,dtype={'period_id':str,'security_id':str,'factor_id':str})
    else:raise ValueError('stream sources must be CSV/Parquet')
    if role=='scores' and set(names)!=set(COLUMNS['scores']):raise ValueError('score whitelist rejects all future fields')
    for frame in batches:
        frame=frame.rename(columns=alias)[COLUMNS[role]].copy()
        if role in ['plans','scores','eligibility']:
            frame['period_id']=frame.period_id.astype(str)
            validate_month_keys(frame.period_id)
            frame=frame.loc[frame.period_id.isin(scope['months'])]
        if scope.get('security_ids'):
            mask=frame.permaticker.isin([int(x.split(':')[-1]) for x in scope['security_ids']]) if role in ['quotes','actions'] else frame.security_id.isin(scope['security_ids'])
            frame=frame.loc[mask]
        if role in ['quotes','actions']:
            frame['date']=pd.to_datetime(frame.date).dt.strftime('%Y-%m-%d')
            if scope.get('quote_event_bounds'):frame=frame.loc[frame.date.between(*scope['quote_event_bounds'])]
        if not frame.empty:yield frame

def stage(connection,refs,scope,chunk_rows):
    receipts={}
    keys={'plans':['period_id','security_id','horizon_id'],'scores':['period_id','security_id','factor_id'],'eligibility':['period_id','security_id'],'quotes':['permaticker','date']}
    for role,ref in refs.items():
        refs_for_role=ref if isinstance(ref,list) else [ref]
        source_infos=[check_source(item) for item in refs_for_role]
        info=source_infos[0] if len(source_infos)==1 else {'sources':source_infos,'bytes':sum(item['bytes'] for item in source_infos),'verification':'each inherited source checked separately'}
        n=0;count=0;consumed=hashlib.sha256()
        frames=(frame for item in refs_for_role for frame in filtered_batches(item,role,scope,chunk_rows))
        for frame in frames:
            frame.to_sql(role,connection,if_exists='append',index=False,chunksize=chunk_rows)
            consumed.update(frame.to_csv(index=False,header=False).encode());n+=len(frame);count+=1
        if not n:
            pd.DataFrame(columns=COLUMNS[role]).to_sql(role,connection,if_exists='replace',index=False)
        if role in keys:connection.execute(f'CREATE UNIQUE INDEX {role}_key ON {role} ({",".join(keys[role])})')
        if role in ['actions','quotes']:connection.execute(f'CREATE INDEX {role}_id_date ON {role}(permaticker,date)')
        if role=='plans':connection.execute('CREATE INDEX plans_month ON plans(period_id,security_id)')
        info.update(consumed_rows=n,stream_batches=count,consumed_partition_sha256=consumed.hexdigest(),max_ingest_batch_rows=chunk_rows)
        receipts[role]=info
    connection.commit();return receipts

def validate_panel(connection,contract):
    horizons=contract['rules']['horizon_ids'];months=contract['scope']['months']
    validate_month_keys(pd.Series(months))
    if len(set(months))!=len(months) or months!=sorted(months):raise ValueError('expected months must be unique and chronological')
    if connection.execute("SELECT count(*) FROM scores s LEFT JOIN eligibility e USING(period_id,security_id) WHERE e.eligible IS NULL OR e.eligible=0").fetchone()[0]:raise ValueError('scores outside eligible universe')
    if connection.execute("SELECT count(*) FROM plans p LEFT JOIN eligibility e USING(period_id,security_id) WHERE e.eligible IS NULL OR e.eligible=0").fetchone()[0]:raise ValueError('plan outside eligible universe')
    for month in months:
        count=connection.execute('SELECT count(*) FROM eligibility WHERE period_id=? AND eligible=1',(month,)).fetchone()[0]
        for h in horizons:
            n=connection.execute('SELECT count(*) FROM plans WHERE period_id=? AND horizon_id=?',(month,h)).fetchone()[0]
            if n!=count:raise ValueError('plans must retain every eligible security and declared horizon')
    if connection.execute('SELECT count(*) FROM plans WHERE horizon_id NOT IN ('+','.join('?' for _ in horizons)+')',horizons).fetchone()[0]:raise ValueError('undeclared label horizon')
    bounds=contract['scope'].get('quote_event_bounds')
    if bounds:
        span=connection.execute('SELECT min(expected_entry_at),max(expected_exit_at) FROM plans').fetchone()
        if span[0] and (bounds[0]>span[0][:10] or bounds[1]<span[1][:10]):raise ValueError('read bounds would truncate planned wealth interval')
    schedule=pd.DataFrame(contract['schedule'])
    if set(schedule)!= {'period_id','factor_id','signal_available_at'} or schedule.duplicated(['period_id','factor_id']).any():raise ValueError('unique explicit score schedule required')
    clocks=schedule.groupby('period_id').signal_available_at.nunique()
    if clocks.gt(1).any() or set(schedule.period_id)!=set(months):raise ValueError('common exact monthly clock required')
    for month,clock in schedule.groupby('period_id').signal_available_at.first().items():
        ts=pd.Timestamp(clock)
        if ts.tzinfo is None:raise ValueError('aware signal clock required')
        for table in ['plans','scores']:
            times=pd.read_sql_query(f'SELECT DISTINCT signal_available_at FROM {table} WHERE period_id=?',connection,params=(month,))
            if any(pd.Timestamp(v)!=ts for v in times.signal_available_at):raise ValueError('input clock differs from bound schedule')
    return schedule

def validate_rights(rights,exceptions):
    for collection,field in [(rights,'economic_event_date'),(exceptions,'event_date')]:
        for record in collection:
            if not re.fullmatch(r'SHARADAR:[1-9][0-9]*',str(record.get('security_id',''))):raise ValueError('canonical rights/exception security ID required')
            date=record.get(field)
            if not isinstance(date,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',date) or pd.Timestamp(date).strftime('%Y-%m-%d')!=date:
                raise ValueError('canonical ISO rights/exception date required')


def safe_wealth(plans,quotes,actions,rights,exceptions,units,**kwargs):
    validate_rights(rights,exceptions)
    values,status=_safe_wealth(plans,quotes,actions,rights,exceptions,units,**kwargs)
    # Inclusive endpoints are a conservative unresolved-right gate, including entry-day events.
    for exception in exceptions:
        affected=status.security_id.eq(exception['security_id']) & status.entry_date.le(exception['event_date']) & status.exit_date.ge(exception['event_date'])
        status.loc[affected,'valuation_status']='action_unresolved'
        status.loc[affected,'missing_reason']='known_unresolved_right_inclusive_window'
        status.loc[affected,['entry_wealth','exit_wealth']]=np.nan
    return status[values.columns],status


def normalize_actions(actions,rights,dictionary):
    """Preserve source values/type alongside explicit same-snapshot routes; no second split."""
    out=actions.copy();out['source_unit_mode_original']=out.source_unit_mode;out['value_numeric_original']=out.value_numeric
    out['unit_route']='unresolved_type_or_unit'
    for idx,row in out.iterrows():
        definition=dictionary.get(row.action)
        if not definition or row.source_unit_mode!=definition['source_unit_mode'] or row.allowed_route!=definition['allowed_route']:continue
        if row.action=='dividend' and row.source_unit_mode=='USD_PER_FIXED_SNAPSHOT_SPLIT_ADJUSTED_SHARE':
            out.loc[idx,'source_unit_mode']=UNIT;out.loc[idx,'unit_route']='keep_already_snapshot_adjusted_dividend'
        elif row.action in SIMPLE_METADATA:
            out.loc[idx,'source_unit_mode']=UNIT;out.loc[idx,'unit_route']='metadata_or_split_evidence_no_quantity_change'
        elif row.action in ['acquisitionby','acquisitionof']:
            out.loc[idx,'unit_route']='typed_relationship_marketcap_never_cash'
        elif row.action in ['acquisitioncash','acquisitioncashusd']:
            candidates=[r for r in rights if r['security_id']=='SHARADAR:'+str(int(row.permaticker)) and r['right_components']['type']=='cash_right']
            if len(candidates)!=1:continue
            r=candidates[0];factor=Decimal(str(r['target_future_split_factor']));nominal=Decimal(str(r['nominal_cash_USD_per_event_target_share']))
            raw=Decimal(str(row.value_numeric));cash=Decimal(str(r['cash_USD_per_snapshot_target_unit']))
            if factor<=0 or not raw.is_finite() or abs(raw-nominal)>Decimal('1e-10') or abs(nominal/factor-cash)>Decimal('1e-10'):continue
            out.loc[idx,'value_numeric']=float(cash);out.loc[idx,'source_unit_mode']=UNIT
            out.loc[idx,'unit_route']='verified_nominal_cash_divide_target_factor_not_marketcap'
    return out

def authorize(contract):
    mode=contract['mode'];scope=contract['scope']
    if mode=='prepare':return
    if mode=='program_fixture':
        if any(not Path(ref['path']).resolve().is_relative_to(HERE/'fixtures') for ref in contract['inputs'].values()):raise ValueError('program fixture mode uses dedicated artificial inputs only')
        return
    if mode=='real_local':
        if len(scope['months'])>3 or not scope.get('security_ids') or len(scope['security_ids'])>32 or max(scope['months'])>='202201':raise ValueError('only explicit small development-era real engineering scope authorized')
        return
    if mode!='formal':raise ValueError('unsupported mode')
    receipt_ref=contract.get('controller_freeze')
    if not receipt_ref:raise ValueError('WAIT_D_AND_CONTROLLER_FREEZE')
    owner=HERE.parents[2]/'中控/新中控接手_2026-12-01'
    if not Path(receipt_ref['path']).resolve().is_relative_to(owner):raise ValueError('controller owns formal freeze')
    receipt=small(receipt_ref);payload={k:v for k,v in contract.items() if k!='controller_freeze'}
    if receipt.get('status')!='PASS_FROZEN_FOR_FORMAL_RESEARCH' or receipt.get('D_numeric_check')!='PASS' or receipt.get('contract_sha256')!=hashlib.sha256(json.dumps(payload,sort_keys=True,ensure_ascii=False).encode()).hexdigest() or receipt.get('implementation_sha256')!=code_bundle_hash():raise ValueError('WAIT_EXACT_INPUT_CODE_RULE_FREEZE')

def group_diagnostics(grouped,labels,rules):
    details=[];stress=[]
    for factor,formed in grouped.groupby('factor_id'):
        for horizon in rules['horizon_ids']:
            answers=labels.loc[labels.horizon_id.eq(horizon)]
            means={};affected=0
            for group in range(1,rules['group_count']+1):
                members=formed.loc[formed.group.eq(group)]
                joined=members.merge(answers,on=['period_id','security_id'],how='left',validate='one_to_one')
                status=joined.label_status.fillna('missing_label_record');valid=status.eq('valid')
                missing=status.loc[~valid].value_counts().to_dict()
                unresolved=status.isin(['delisted_unresolved','action_unresolved'])
                details.append({'factor_id':factor,'horizon_id':horizon,'group':group,'formed_count':len(members),'valid_label_count':int(valid.sum()),'coverage':valid.mean() if len(members) else np.nan,'missing_reason_counts':json.dumps(missing,sort_keys=True),'terminal_action_missing':int(unresolved.sum())})
                if group in [1,rules['group_count']]:
                    affected+=int(unresolved.sum());values=joined.forward_return.copy();values.loc[unresolved]=-1.
                    means[group]=values.mean() if values.notna().sum()>=rules['min_group_labels'] else np.nan
            if affected:
                stress.append({'factor_id':factor,'horizon_id':horizon,'scenario':'ASSUMPTION_ONLY_UNRESOLVED_TAIL_TERMINAL_ACTION_MINUS_ONE','assigned_missing_rows':affected,'Q1_scenario_mean':means[1],'Qtop_scenario_mean':means[rules['group_count']],'scenario_gross_spread':means[rules['group_count']]-means[1],'boundary':'not actual labels, not a guaranteed lower bound; other missing outcomes stay missing; no IC/inference or adoption decision'})
    return pd.DataFrame(details),pd.DataFrame(stress,columns=['factor_id','horizon_id','scenario','assigned_missing_rows','Q1_scenario_mean','Qtop_scenario_mean','scenario_gross_spread','boundary'])


def summarize(metrics,blocks):
    rows=[]
    for block,bounds in blocks.items():
        subset=metrics.loc[metrics.period_id.between(*bounds)]
        for (factor,horizon),group in subset.groupby(['factor_id','horizon_id']):
            rows.append({'time_block':block,'factor_id':factor,'horizon_id':horizon,'expected_periods':len(group),'defined_ic':int(group.rank_ic.notna().sum()),'defined_spread':int(group.gross_spread.notna().sum()),'mean_ic_descriptive':group.rank_ic.mean(),'mean_gross_spread_descriptive':group.gross_spread.mean(),'inference':'not_run_no_iid_or_HAC_claim'})
    return pd.DataFrame(rows)

def run(contract_path,run_id):
    contract=json.loads(Path(contract_path).read_text());authorize(contract)
    if not run_id or Path(run_id).name!=run_id:raise ValueError('new simple run ID required')
    out=HERE/'runs'/run_id;out.mkdir(parents=True,exist_ok=False)
    state={'status':'RUNNING','mode':contract['mode'],'formal_research':contract['mode']=='formal','contract_path':str(Path(contract_path).resolve()),'contract_sha256':digest(contract_path),'implementation_sha256':code_bundle_hash(),'labels_generated':0,'real_local_or_fixture_not_factor_efficacy':contract['mode']!='formal'}
    dump(out/'state.json',state);connection=sqlite3.connect(out/'staging.sqlite');connection.execute('PRAGMA temp_store=FILE')
    try:
        chunk_rows=int(contract['chunk_rows'])
        if chunk_rows<1:raise ValueError('positive ingestion/work chunk size required')
        receipts=stage(connection,contract['inputs'],contract['scope'],chunk_rows);dump(out/'consumed_sources.json',receipts)
        if contract['mode']=='prepare':
            state['status']='PREPARED_NO_LABELS_OR_EVALUATION';dump(out/'state.json',state);return out
        schedule=validate_panel(connection,contract)
        rights=small(contract['rights']);exceptions=small(contract['exceptions']);policy=small(contract['buyer_role_policy'])
        dictionary_frame=small(contract['unit_dictionary']);dictionary=dictionary_frame.set_index('action').to_dict('index')
        all_metrics=[];old_top={};totals=[]
        for month in contract['scope']['months']:
            directory=out/month;directory.mkdir()
            label_path=directory/'labels.csv';status_path=directory/'wealth_status.csv';action_path=directory/'unit_routes.csv';header=True;action_header=True
            cursor=connection.execute('SELECT * FROM plans WHERE period_id=? ORDER BY security_id,horizon_id',(month,));names=[c[0] for c in cursor.description]
            while batch:=cursor.fetchmany(chunk_rows):
                plans=pd.DataFrame(batch,columns=names)
                # Query all securities in this bounded plan work unit together; no whole-source load.
                ids=sorted({int(s.split(':')[-1]) for s in plans.security_id})
                lo=pd.to_datetime(plans.expected_entry_at,utc=True).min().strftime('%Y-%m-%d');hi=pd.to_datetime(plans.expected_exit_at,utc=True).max().strftime('%Y-%m-%d')
                markers=','.join('?' for _ in ids)
                quotes=pd.read_sql_query(f'SELECT * FROM quotes WHERE permaticker IN ({markers}) AND date BETWEEN ? AND ?',connection,params=(*ids,lo,hi))
                actions=pd.read_sql_query(f'SELECT * FROM actions WHERE permaticker IN ({markers}) AND date BETWEEN ? AND ?',connection,params=(*ids,lo,hi))
                normalized=normalize_actions(actions,rights,dictionary)
                normalized.to_csv(action_path,mode='a',header=action_header,index=False);action_header=False
                valuation,status=safe_wealth(plans,quotes,normalized[COLUMNS['actions']],rights,exceptions,unit_contract(contract['snapshot_id']),buyer_role_policy=policy)
                labels,_=build_labels_from_wealth(plans,valuation,as_of=contract['label_as_of'],accepted_policy_id=valuation.valuation_policy_id.iloc[0],expected_horizons=contract['rules']['horizon_ids'])
                labels.to_csv(label_path,mode='a',header=header,index=False);status.to_csv(status_path,mode='a',header=header,index=False);header=False;state['labels_generated']+=len(labels)
            # Complete monthly cross-section is the statistical work unit, never per-security IC/ranks.
            labels=pd.read_csv(label_path,dtype={'period_id':str}) if label_path.exists() else pd.DataFrame(columns=LABEL_COLUMNS)
            scores=pd.read_sql_query('SELECT * FROM scores WHERE period_id=?',connection,params=(month,))
            eligible=pd.read_sql_query('SELECT period_id,security_id FROM eligibility WHERE period_id=? AND eligible=1',connection,params=(month,))
            raw_count=connection.execute('SELECT count(*) FROM eligibility WHERE period_id=?',(month,)).fetchone()[0]
            metrics,groups=evaluate_arithmetic(scores[SCORE_COLUMNS],labels,eligible,contract['rules'],None,schedule.loc[schedule.period_id.eq(month),['period_id','factor_id']])
            grouped=form_groups(scores[SCORE_COLUMNS],contract['rules']['group_count'],contract['rules']['tie_policy'])
            diagnostics,stress=group_diagnostics(grouped,labels,contract['rules'])
            diagnostics.insert(0,'period_id',month);stress.insert(0,'period_id',month)
            diagnostics.to_csv(directory/'group_label_diagnostics.csv',index=False);stress.to_csv(directory/'tail_downside_assumption_scenario.csv',index=False)
            scores.groupby('factor_id').score.agg(['count','mean','std','min','max']).to_csv(directory/'score_scale_descriptive.csv')
            for factor in contract['factor_metadata']:
                top=set(grouped.loc[grouped.factor_id.eq(factor)&grouped.group.eq(contract['rules']['group_count']),'security_id'])
                previous=old_top.get(factor);change=np.nan if previous is None or not top else len(top-previous)/len(top)
                metrics.loc[metrics.factor_id.eq(factor),'membership_change']=change
                if top:old_top[factor]=top
                else:old_top.pop(factor,None)
            metrics['source_security_months']=raw_count;metrics['usage_scope']=contract['mode'];metrics['time_block']='unassigned'
            for block,bounds in contract['time_blocks'].items():metrics.loc[metrics.period_id.between(*bounds),'time_block']=block
            metrics['direction']=metrics.factor_id.map({k:v['direction'] for k,v in contract['factor_metadata'].items()})
            metrics.to_csv(directory/'per_period.csv',index=False);groups.to_csv(directory/'groups_gross.csv',index=False)
            scores.to_csv(directory/'score_only.csv',index=False)
            all_metrics.append(metrics);totals.append({'period_id':month,'source_denominator':raw_count,'eligible_denominator':len(eligible),'labels':len(labels),'label_status_counts':labels.label_status.value_counts().to_dict(),'score_rows':len(scores)})
            dump(out/'progress.json',{'last_complete_period':month,'labels_generated':state['labels_generated']})
        combined=pd.concat(all_metrics,ignore_index=True);combined.to_csv(out/'per_period.csv',index=False)
        summarize(combined,contract['time_blocks']).to_csv(out/'time_blocks_descriptive.csv',index=False)
        dump(out/'denominators.json',totals)
        (out/'REPORT.md').write_text('# 单项评价程序输出\n\n用途：'+contract['mode']+'。非正式模式不构成因子有效性证据。\n\n方向、RankIC、五组或测试分组毛收益、覆盖和成员更替见逐期表；时间块仅描述，不宣称统计显著性。成员更替是新增Top成员数/本期Top人数，不是组合权重换手。没有训练模型或执行成本。所有证券先完成本月分组，再连接标签。\n')
        state['status']='COMPLETED_PROGRAM_PATH_ONLY' if contract['mode']!='formal' else 'COMPLETED_FROZEN_RESEARCH';dump(out/'state.json',state)
    except Exception as exc:
        state.update(status='FAILED_RETAINED',error=repr(exc));dump(out/'state.json',state);(out/'failure_traceback.txt').write_text(traceback.format_exc());raise
    finally:connection.close()
    return out

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--contract',required=True,type=Path);parser.add_argument('--run-id',required=True)
    args=parser.parse_args();print(run(args.contract,args.run_id))
