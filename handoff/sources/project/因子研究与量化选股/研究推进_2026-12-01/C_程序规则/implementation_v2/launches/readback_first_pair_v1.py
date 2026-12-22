"""Independent output completeness readback after the uniquely launched frozen run terminates."""
from pathlib import Path
from collections import Counter
from datetime import datetime,timezone
import json,sqlite3,sys,hashlib
import pandas as pd,numpy as np
HERE=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(HERE));import pipeline
NAME='first_pair_native_2010_2025_v1';RUN=HERE/'runs'/NAME
state=json.loads((RUN/'state.json').read_text());launch=json.loads((HERE/'launches'/f'{NAME}.json').read_text())
if state['status']!='COMPLETED_FROZEN_RESEARCH' or launch['status']!='COMPLETED':raise SystemExit('WAIT terminal successful state required; never relaunch')
contract=json.loads(Path(state['contract_path']).read_text());pipeline.authorize(contract)
issues=[]
def check(condition,message):
 if not condition:issues.append(message)
check(pipeline.code_bundle_hash()==state['implementation_sha256']=='4574e45b7a80b57a6eecd8749ca0f058028c8d53b68583080fa4b59a7e03cf77','fixed code bundle mismatch')
check(pipeline.digest(state['contract_path'])==state['contract_sha256']=='b0dd8e477b81c9eb7976806dd47f8c6271c6825225ad296aeb9d69efe1eb73ba','frozen contract changed')
connection=sqlite3.connect(f'file:{RUN}/staging.sqlite?mode=ro',uri=True)
months=contract['scope']['months'];horizons=contract['rules']['horizon_ids'];schedule=pd.DataFrame(contract['schedule'])
metrics=pd.read_csv(RUN/'per_period.csv',dtype={'period_id':str});keys=['period_id','factor_id','horizon_id']
expected={(r.period_id,r.factor_id,h) for r in schedule.itertuples() for h in horizons}
check(not metrics.duplicated(keys).any() and set(map(tuple,metrics[keys].itertuples(index=False,name=None)))==expected,'metric schedule/horizon keys incomplete')
labels_total=0;groups_total=0;source_total=0;eligible_total=0;statuses=Counter();period_receipts=[]
for month in months:
 directory=RUN/month
 labels=pd.read_csv(directory/'labels.csv',dtype={'period_id':str});labelkeys=['period_id','security_id','horizon_id']
 plans=pd.read_sql_query('SELECT period_id,security_id,horizon_id FROM plans WHERE period_id=?',connection,params=(month,))
 actual=set(map(tuple,labels[labelkeys].itertuples(index=False,name=None)));expected_plan=set(map(tuple,plans.itertuples(index=False,name=None)))
 check(not labels.duplicated(labelkeys).any() and actual==expected_plan,f'{month}: label plan keys lost/duplicated')
 valid=labels.label_status.eq('valid');returns=pd.to_numeric(labels.forward_return,errors='raise')
 check(np.isfinite(returns.loc[valid]).all() and returns.loc[valid].ge(-1).all() and returns.loc[~valid].isna().all(),f'{month}: invalid numeric labels')
 check(labels.return_unit.eq('decimal').all(),f'{month}: return units')
 timestamps={c:pd.to_datetime(labels[c],utc=True) for c in ['signal_available_at','entry_at','exit_at','expected_entry_at','expected_exit_at','label_as_of']}
 check((timestamps['signal_available_at'].lt(timestamps['expected_entry_at']) & timestamps['expected_entry_at'].lt(timestamps['expected_exit_at'])).all(),f'{month}: causal intervals')
 check((timestamps['entry_at'].loc[valid].eq(timestamps['expected_entry_at'].loc[valid]) & timestamps['exit_at'].loc[valid].eq(timestamps['expected_exit_at'].loc[valid]) & timestamps['label_as_of'].loc[valid].ge(timestamps['expected_exit_at'].loc[valid])).all(),f'{month}: horizon shortening/maturity')
 source_count=connection.execute('SELECT count(*) FROM eligibility WHERE period_id=?',(month,)).fetchone()[0]
 eligible_count=connection.execute('SELECT count(*) FROM eligibility WHERE period_id=? AND eligible=1',(month,)).fetchone()[0]
 check(len(labels)==eligible_count*len(horizons),f'{month}: complete eligible horizon denominator')
 groups=pd.read_csv(directory/'groups_gross.csv',dtype={'period_id':str});per=metrics.loc[metrics.period_id.eq(month)]
 sums=groups.groupby(['factor_id','horizon_id'])[['formed_count','labeled_count']].sum().reset_index().merge(per,on=['factor_id','horizon_id'],validate='one_to_one')
 check((sums.formed_count.eq(sums.n_scored)&sums.labeled_count.eq(sums.n_paired)).all(),f'{month}: group membership/label counts')
 check(per.eligible_total.eq(eligible_count).all() and per.source_security_months.eq(source_count).all(),f'{month}: metric denominators')
 statuses.update(labels.label_status.value_counts().to_dict());labels_total+=len(labels);groups_total+=len(groups);source_total+=source_count;eligible_total+=eligible_count
 period_receipts.append({'period_id':month,'labels':len(labels),'source_security_months':source_count,'eligible_security_months':eligible_count,'valid_labels':int(valid.sum())})
connection.close()
consumed=json.loads((RUN/'consumed_sources.json').read_text());progress=json.loads((RUN/'progress.json').read_text())
check(len(months)==192 and len(schedule)==384 and len(metrics)==1152 and groups_total==5760,'full predeclared panel dimensions')
check(labels_total==1469646==state['labels_generated']==progress['labels_generated'],'all labels emitted')
check(source_total==4041984 and eligible_total==489882,'full source/eligible denominator totals')
check(consumed['scores']['consumed_rows']==865408,'D combined score count')
check(progress['last_complete_period']=='202512','final expected month not completed')
result={'status':'PASS_EXECUTION_COMPLETENESS_NOT_FACTOR_ACCEPTANCE' if not issues else 'ISSUES','checked_at_utc':datetime.now(timezone.utc).isoformat(),'command':f'{sys.executable} {Path(__file__).resolve()}','readback_code_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),'run_directory':str(RUN),'state':state,'launch_receipt':launch,'counts':{'months':len(months),'score_batches':len(schedule),'metric_rows':len(metrics),'group_rows':groups_total,'labels':labels_total,'source_security_months':source_total,'eligible_security_months':eligible_total,'score_rows':consumed['scores']['consumed_rows']},'label_status_counts':dict(statuses),'metric_status_counts':metrics.groupby(['factor_id','horizon_id','ic_status','spread_status']).size().rename('periods').reset_index().to_dict('records'),'period_readback':period_receipts,'issues':issues,'not_claimed':['factor efficacy acceptance','HAC/Holm uncertainty or common-sample blend acceptance','net tradability/cost/capacity','perfect historical identity or rights completeness'],'frozen_parameters_or_data_modified':False,'relaunch_performed':False}
pipeline.dump(RUN/'execution_readback.json',result)
print(json.dumps({k:result[k] for k in ['status','counts','label_status_counts','issues']},ensure_ascii=False))
