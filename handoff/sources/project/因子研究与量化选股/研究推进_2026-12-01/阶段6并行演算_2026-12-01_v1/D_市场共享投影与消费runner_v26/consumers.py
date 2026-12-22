"""Adapters only: arithmetic/qcut remain the frozen A18/Q9 implementations."""
from pathlib import Path
from datetime import datetime
from collections import Counter
import json,math
import pyarrow as pa,pyarrow.parquet as pq
from gate import load_module
from status_policy import classify,STRICT,FINITE_PROPOSAL
from spool import atomic_json
HERE=Path(__file__).resolve().parent
K=load_module('d26_a18_math',HERE.parent/'A_FAM_Beta数学与投影预算_v18/math_kernel.py')
Q=load_module('d26_qcut',HERE.parent/'A_完整总体与市场余项_v9/source_qcut.py')
def location(row):return {'kind':'monthly','bucket':row['v16_bucket'],'file_ordinal':row['v16_file_ordinal']}
def adapt_monthly(rows,clock,policy):
    out=[]
    for row in rows:
        r=dict(row);r['v16_locator']=location(r)
        n=r['vendor_observed_month_count']
        if type(n)is not int or n<1 or type(r['vendor_left_censored'])is not bool:raise ValueError('INVALID_AGE_DOMAIN')
        r['nominal_price_state']='VALID' if r['nominal_price_quality_ready'] and r['last_observed_closeunadj']is not None else 'UNKNOWN'
        c=classify(r['monthly_price_index_return_last_observed'],r['monthly_return_status'],r['assumed_available_at'],clock,'monthly',policy,quality_mask=r['endpoint_field_issue_mask'])
        r['return_state']=c.state;r['return_reason']=c.reason;out.append(r)
    return out

def monthly_outputs(rows,targets,month,clock,policy):
    rows=adapt_monthly(rows,clock,policy);diags=[107345,108317,108939]
    age=K.standalone_age(rows,targets,month,clock)
    diagnostics=K.standalone_age(rows,diags,month,clock)
    for r in age+diagnostics:
        if r['status']=='SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED':r['status']='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED'
        r.update(source_id='OSAP:2026.10:FirmAge',actual_available_at=None,actual_published_at=None,availability_basis='ASSUMED_NEXT_XNAS_SESSION_ONLY',output_scope='TARGET_POOL'if r in age else 'FIXED_DIAGNOSTIC_NOT_FAM_REFERENCE')
    for r in diagnostics:r['output_scope']='FIXED_DIAGNOSTIC_NOT_FAM_REFERENCE'
    fam=K.fam_endpoint(rows,targets,month,clock,lambda ages:Q.source(ages,5)[0])
    lookup={(r['permaticker'],K.month_index(r['month'])):r for r in rows};end=K.month_index(month)
    # Ranking uses full endpoint reference, independent of finite momentum.
    rankclocks=[r['assumed_available_at']for r in rows if r['month']==month and r['permaticker']in targets]
    for z in fam:
        deps=[lookup.get((z['permaticker'],end-j))for j in range(6)]
        z['return_states']=[{'month_index':end-j,'state':r['return_state'],'reason':r['return_reason'],'locator':r['v16_locator']}if r else {'month_index':end-j,'state':'NO_OBSERVED_MONTH','reason':'NO_CARRIER','locator':None}for j,r in enumerate(deps)]
        times=rankclocks+[r['assumed_available_at']for r in deps if r]
        z['latest_input_assumed_available_at']=max(times).isoformat()if times else None
        z['actual_available_at']=None;z['actual_published_at']=None;z['policy']=policy;z['source_id']='OSAP:2026.10:FirmAgeMom';z['decision_at']=clock.isoformat();z['availability_basis']='ASSUMED_NEXT_XNAS_SESSION_ONLY'
    return age,diagnostics,fam

def tail_rows(rows,clock,policy,max_rows=526039):
    values=[];counts=Counter();unknown=[];n=0;latest=None;held_count=0
    for r in rows:
        n+=1
        if n>max_rows or n*64>134217728:raise ValueError('MONTH_MATERIALIZATION_CAP')
        clockval=r['assumed_available_at']
        if clockval is not None and (latest is None or clockval>latest):latest=clockval
        c=classify(r['price_index_return'],r['return_status'],clockval,clock,'daily',policy,quality_mask=r['field_issue_mask'])
        counts[c.state+':'+c.reason]+=1
        if c.state=='VALID':values.append(c.value)
        elif c.state=='HELD':
            held_count+=1
            if len(unknown)<10:unknown.append((r['v16_bucket'],r['v16_file_ordinal'],c.reason))
    common={'population_rows':n,'counts':dict(counts),'held_count':held_count,'held_locator_examples':unknown,'policy':policy,'latest_input_assumed_available_at':latest.isoformat()if latest else None}
    if held_count:return dict(value=None,status='HELD_INCOMPLETE_REFERENCE',**common)
    z=K.tail_factor(values);z.update(common)
    if z['status']=='ALL_SOURCE_NULL':z['status']='NO_VALID_NATIVE_REFERENCE_ROWS'
    return z

def beta_endpoint(rows,tail,clock,policy):
    adapted=adapt_monthly(rows,clock,policy);adapted.sort(key=lambda r:r['month']);adapted=adapted[-120:]
    deps=[];clocks=[]
    available=[r['assumed_available_at']for r in adapted if r['assumed_available_at']is not None]
    for r in adapted:
        t=tail.get(r['month'])
        if t and t.get('latest_input_assumed_available_at'):available.append(datetime.fromisoformat(t['latest_input_assumed_available_at']))
    meta={'window_locators':[{'month':r['month'],'locator':r['v16_locator'],'return_state':r['return_state'],'return_reason':r['return_reason']}for r in adapted], 'latest_input_assumed_available_at':max(available).isoformat()if available else None,'actual_available_at':None,'actual_published_at':None}
    for r in adapted:
        t=tail.get(r['month']);state=r['return_state'];v=r['monthly_price_index_return_last_observed']
        if state=='HELD' or not t or not t['status'].startswith('FINITE_'):
            return {**meta,'definition_version':(K.BETA_VERSION if policy==STRICT else 'PROJECT_SHARADAR_FINITE_VALID_REFERENCE_TAIL_BETA120ROWS_v2'),'value':None,'status':'HELD_WINDOW_DEPENDENCY','reason':r['return_reason'] if state=='HELD' else (t or {}).get('status','MISSING_MARKET_MONTH'),'window_observed_rows':len(adapted),'policy':policy}
        # Only the separately adopted v2 native-domain exclusions may drop pairs.
        if state=='EXCLUDED_NATIVE_DOMAIN' and policy!=FINITE_PROPOSAL:raise ValueError('UNADOPTED_PAIR_DOMAIN')
        deps.append({'month':r['month'],'ret':v if state=='VALID' else None,'tailex':float(t['value'])})
        clocks.append(r['assumed_available_at'])
        if t.get('latest_input_assumed_available_at'):clocks.append(datetime.fromisoformat(t['latest_input_assumed_available_at']))
    if not deps:return {'value':None,'status':'NO_OBSERVED_TARGET_HISTORY','policy':policy}
    z=K.rolling_beta(deps)[-1];z.update(meta);z.update(definition_version=(K.BETA_VERSION if policy==STRICT else 'PROJECT_SHARADAR_FINITE_VALID_REFERENCE_TAIL_BETA120ROWS_v2'),policy=policy,actual_available_at=None,actual_published_at=None,latest_input_assumed_available_at=max(clocks).isoformat(),native_excluded_pair_rows=sum(r['return_state']=='EXCLUDED_NATIVE_DOMAIN'for r in adapted))
    return z

def consume_monthly(run,projection,targets,c):
    root=Path(run);month=c['target']['month'];clock=datetime.fromisoformat(c['target']['decision_at']);policy=c['policy'];context=[]
    # Keep only seven calendar slots for global FAM; Beta consumes one bucket at a time.
    floor=K.month_index(month)-6
    for p in projection['parts']:
        if p['kind']!='monthly':continue
        with (root/'spool'/p['key']/'data.parquet').open('rb')as source:t=pq.read_table(source)
        if t.nbytes>c['budgets']['target_history_Arrow_bytes_cap']:raise ValueError('TARGET_ARROW_CAP')
        context.extend(r for r in t.to_pylist()if K.month_index(r['month'])>=floor)
    if len(context)>c['budgets']['FAM_grid_cells_max']+21:raise ValueError('FAM_CONTEXT_CAP')
    age,diags,fam=monthly_outputs(context,targets,month,clock,policy)
    for name,rows in [('age',age),('age_diagnostics',diags),('fam',fam)]:atomic_json(root/(name+'.json'),rows)
    return {'Age':len(age),'diagnostics':len(diags),'FAM':len(fam)}

def consume_daily_beta(run,projection,targets,c):
    root=Path(run);clock=datetime.fromisoformat(c['target']['decision_at']);policy=c['policy'];index={};unknown_month=False
    for p in projection['parts']:
        if p['kind']!='daily':continue
        for sub in p['partitions']:
            if sub['month']=='__UNKNOWN_MONTH__':unknown_month=True
            index.setdefault(sub['month'],[]).append([p['key'],sub])
    if len(index)>c['budgets']['tail_months_max']:raise ValueError('MONTH_COUNT_CAP')
    tail={};(root/'tail').mkdir(exist_ok=True)
    for month,parts in sorted(index.items()):
        n=sum(s['rows']for key,s in parts)
        if n>526039 or n*64>134217728:raise ValueError('PROVEN_MONTH_BOUND_EXCEEDED')
        out=root/'tail'/(month+'.json')
        if out.exists():
            old=json.loads(out.read_text())
            if old['input_partitions']!=parts or old['policy']!=policy:raise ValueError('TAIL_CHECKPOINT_DRIFT')
            tail[month]=old;continue
        def stream_rows():
            for key,s in parts:
                pf=pq.ParquetFile(root/'spool'/key/'data.parquet')
                for batch in pf.iter_batches(batch_size=8192,row_groups=[s['row_group']],use_threads=False):
                    yield from batch.to_pylist()
        z=tail_rows(stream_rows(),clock,policy)
        if unknown_month:z.update(value=None,status='HELD_UNKNOWN_DATE_AFFECTS_REFERENCE')
        z.update(month=month,input_partitions=parts)
        atomic_json(out,z);tail[month]=z
        print('TAIL_COMMITTED',month,z['status'],flush=True)
    beta=[]
    for p in projection['parts']:
        if p['kind']!='monthly':continue
        rows=pq.read_table(root/'spool'/p['key']/'data.parquet').to_pylist();by={}
        for r in rows:
            if r['permaticker']in targets:by.setdefault(r['permaticker'],[]).append(r)
        for native,history in sorted(by.items()):
            history.sort(key=lambda r:r['month'])
            z=beta_endpoint(history,tail,clock,policy)if history[-1]['month']==c['target']['month']else {'value':None,'status':'NO_OBSERVED_TARGET_MONTH'}
            beta.append(dict(permaticker=native,month=c['target']['month'],source_id='OSAP:2026.10:BetaTailRisk',**z))
    present={r['permaticker']for r in beta}
    beta.extend({'permaticker':n,'value':None,'status':'NO_OBSERVED_TARGET_HISTORY'}for n in targets if n not in present)
    if len(beta)!=len(targets)or len({r['permaticker']for r in beta})!=len(targets):raise ValueError('BETA_OUTPUT_KEY_LOSS')
    atomic_json(root/'beta.json',beta);return {'tail_months':len(tail),'Beta':len(beta)}
