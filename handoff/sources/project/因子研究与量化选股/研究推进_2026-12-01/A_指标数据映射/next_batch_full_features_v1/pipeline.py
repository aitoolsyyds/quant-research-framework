"""Preflight -> accepted-case regression -> 64 bounded buckets -> monthly scores."""
from pathlib import Path
import argparse
import hashlib
import json
import sys
from datetime import datetime,timezone

sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from kernel import Calendar,calculate,UNITS,REASONS,NAT

OUT=Path(__file__).resolve().parent
A=OUT.parent;WORK=A.parent;ROOT=WORK.parent
B=WORK/'B_数据适配';CTRL=ROOT/'中控/新中控接手_2026-12-01'
CANON=ROOT/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'
STORE=B/'full_daily_v1/store'
OLD=A/'next_batch_numeric_v1'
SOURCE_IDS=['OSAP:2026.10:Mom6m','JKP153:ret_3_1','JKP153:ret_6_1','JKP153:ret_60_12',
            'OSAP:2026.10:LRreversal','OSAP:2026.10:DolVol','TALIB::STDDEV']
COLS=['permaticker','date','closeadj','close','volume','field_issue_mask','available_at']


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(p):return json.loads(Path(p).read_text())
def put(name,value):
    path=OUT/name
    tmp=path.with_suffix(path.suffix+'.tmp')
    tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
    tmp.replace(path)
def stamp():return datetime.now(timezone.utc).isoformat()
def code_hashes():return {str(p):sha(p) for p in [OUT/'kernel.py',OUT/'pipeline.py']}
def calendar(config):
    c=pd.read_csv(config['calendar']).rename(columns={'close':'close_at'})
    c['session_date']=pd.to_datetime(c.session_date)
    return Calendar(c)


def preflight():
    canonical=read(CANON);store=read(STORE/'manifest.json')
    assert canonical['canonical_entry']==str(CANON)
    eligible_path=Path(canonical['datasets']['eligibility'])
    assert '/review_batch_v2/derived/' in str(eligible_path)
    assert store['data_complete'] and store['status']=='COMPLETE'
    assert read(CTRL/'A_下一批数值中控验收.json')['status']=='PASS_TEN_ID_NINE_KERNEL_CASE_NUMERICS_AND_CLOCKS'
    assert read(CTRL/'B_全源日线接口中控验收.json')['status']=='PASS_FULL_DAILY_CONSUMER_WITH_TIME_FIX'
    specs=[s for sid in SOURCE_IDS for s in read(OLD/'accepted_numeric_specs.json')['specs'] if s['source_id']==sid]
    assert len(specs)==7 and len({s['execution_unit'] for s in specs})==6
    filters=[('score_month','>=',201001),('score_month','<=',202512)]
    all_status=pq.read_table(eligible_path,columns=['score_month','eligible','eligibility_unknown','eligibility_reason'],filters=filters)
    funnel=all_status.group_by(['score_month','eligible','eligibility_unknown','eligibility_reason']).aggregate([('score_month','count')]).to_pandas().rename(columns={'score_month_count':'rows'})
    funnel.to_csv(OUT/'qualification_funnel.csv',index=False)
    source_rows=all_status.num_rows
    del all_status
    cols=['score_month','permaticker','security_id','eligibility_asof_utc','venue_has_paired_history_events',
          'venue_evidence_basis','last_trade_session_inclusive','label_availability_filters_membership']
    keys=pq.read_table(eligible_path,columns=cols,filters=filters+[('eligible','=',True)]).to_pandas()
    keys=keys.sort_values(['score_month','permaticker']).reset_index(drop=True)
    keys['key_index']=np.arange(len(keys),dtype=np.int64)
    assert len(keys)==canonical['counters']['eligible_security_months']==489882
    assert not keys.duplicated(['score_month','permaticker']).any()
    assert keys.security_id.eq('SHARADAR:'+keys.permaticker.astype(str)).all()
    assert keys.last_trade_session_inclusive.all() and not keys.label_availability_filters_membership.any()
    config={'version':'next-batch-full-features-v1.0.0','status':'PREFLIGHT_BOUND_NOT_EFFECT_AUTHORIZATION',
            'period_start':201001,'period_end':202512,'source_ids':SOURCE_IDS,'units':UNITS,'specs':specs,
            'canonical_entry':str(CANON),'eligibility':str(eligible_path),'calendar':canonical['calendar']['path'],
            'store':str(STORE),'snapshot_id':store['snapshot_id'],'calendar_grid_start':'1990-01 metadata grid;source data retained from1997-12-31',
            'preheat':'all available source history per selected native class,not old2008 endpoint cutoff',
            'fields':COLS,'universe':'conditional supplier reconstructed historical Nasdaq ordinary common equity;not current survivors/Nasdaq100',
            'score_clock':'actual last session of t close UTC+1second;all7 IDs lagged',
            'score_method':'average tie rank / number of valid eligible numerical values,per source_id+month;ascending oriented value;NaN excluded but row retained',
            'STDDEV':'raw only;direction,oriented_value,score null',
            'alias':'Mom6m andret_6_1 same unit,computed once;source records retained;not independent discoveries',
            'missing_rules':REASONS,'rights_exceptions':canonical['datasets']['rights_use_exceptions'],
            'output_key':['period_id','security_id','source_id','definition_version','snapshot_id'],
            'eligibility_order':'canonical eligible=true first,then numerical reasons,then direction once andpercentile without future labels',
            'ineligible_rows':'not feature targets;all source eligibility states retained as qualification_funnel.csv counts with canonical source binding',
            'wait_delayed':[{'source_id':sid,'status':'WAIT_DELAYED_UNIVERSE_INTERFACE','reason':'actual delayed decision-date qualification not accepted;not substituted with old month-end universe'} for sid in ['OSAP:2026.10:High52','OSAP:2026.10:MaxRet','OSAP:2026.10:VolSD']],
            'no_outcomes':True,'no_IC_groups_backtest':True,'effect_policy':'requires separate controller preregistration;not run here',
            'resumption':'one immutable checkpoint per bucket,matching input/config/code bindings required;no source bucket reread on valid resume'}
    cal=calendar(config)
    actual=cal.score[cal.month_ids(keys.score_month.unique())]-1_000_000_000
    clocks=dict(zip(keys.score_month.unique(),actual))
    asof=pd.DatetimeIndex(pd.to_datetime(keys.eligibility_asof_utc,utc=True)).as_unit('ns').asi8
    assert np.array_equal(asof,keys.score_month.map(clocks).to_numpy(np.int64))
    keys.to_parquet(OUT/'eligible_keys.parquet',index=False)
    paths=[CANON,eligible_path,Path(config['calendar']),STORE/'manifest.json',Path(store['security_index']),
           B/'full_daily_v1/daily_store.py',B/'full_daily_v1/reader_contract.json',
           OLD/'accepted_numeric_specs.json',OLD/'numeric_results.json',OLD/'real_input_21.parquet',
           OLD/'calculator.py',CTRL/'A_下一批数值中控验收.json',CTRL/'B_全源日线接口中控验收.json',
           Path(config['rights_exceptions']),OUT/'eligible_keys.parquet']
    config['bindings']={str(p):{'sha256':sha(p),'bytes':p.stat().st_size} for p in paths}
    config['code']=code_hashes()
    config['bucket_stat_bindings']={str(STORE/f'bucket_{b:02d}.parquet'):{'bytes':(STORE/f'bucket_{b:02d}.parquet').stat().st_size,'mtime_ns':(STORE/f'bucket_{b:02d}.parquet').stat().st_mtime_ns} for b in range(64)}
    config['frozen_A_files']={str(p):sha(p) for p in A.rglob('*') if p.is_file() and OUT not in p.parents}
    put('config.json',config)
    put('preflight.json',{'status':'PASS','canonical':str(CANON),'canonical_eligibility':str(eligible_path),
                           'source_security_months':source_rows,'eligible_security_months':len(keys),'native_classes':int(keys.permaticker.nunique()),
                           'expected_feature_rows':len(keys)*7,'periods':192,'bucket_reads_planned':64,
                           'no_original_stocks_scan':True,'config_sha256':sha(OUT/'config.json'),'code':config['code']})
    print('PREFLIGHT PASS',len(keys),'eligible keys;',keys.permaticker.nunique(),'classes',flush=True)


def check_bindings(config):
    assert code_hashes()==config['code'],'code changed;redo preflight+case validation'
    for p,receipt in config['bindings'].items():
        assert Path(p).stat().st_size==receipt['bytes'] and sha(p)==receipt['sha256'],p
    for p,stat in config['bucket_stat_bindings'].items():
        s=Path(p).stat();assert s.st_size==stat['bytes'] and s.st_mtime_ns==stat['mtime_ns'],p


def validate():
    config=read(OUT/'config.json');check_bindings(config);cal=calendar(config)
    cases=[r for r in read(OLD/'numeric_results.json') if r['source_id'] in SOURCE_IDS]
    inputs=pq.read_table(OLD/'real_input_21.parquet').to_pandas()
    exceptions=read(config['rights_exceptions']);results=[]
    for pid,rows in inputs.groupby('permaticker',sort=False):
        cc=[r for r in cases if r['permaticker']==pid];periods=sorted({r['period_id'] for r in cc})
        got=calculate(rows,periods,cal,exceptions);lookup={p:i for i,p in enumerate(periods)}
        for r in cc:
            i=lookup[r['period_id']];u=UNITS.index(r['execution_unit']);v=got['raw'][i,u]
            reason=REASONS[int(got['reason'][i,u])]
            ok=(not np.isfinite(v) and r['raw_value'] is None and reason==r['exclusion_reason'])
            if r['raw_value'] is not None:
                ok=np.isclose(v,r['raw_value'],atol=1e-12,rtol=1e-11) and reason==''
                ok=bool(ok and got['latest'][i,u]==pd.Timestamp(r['latest_input_available_at']).value)
            results.append({'source_id':r['source_id'],'security_id':r['security_id'],'period_id':r['period_id'],
                            'old_raw':r['raw_value'],'optimized_raw':float(v) if np.isfinite(v) else None,'reason':reason,'pass':bool(ok)})
    checks={'all_889_authoritatively_accepted_cases':len(results)==889 and all(r['pass'] for r in results)}
    # Actual-row perturbations,compared with the old reference kernel's observed
    # behavior for gaps;new vectorized kernel must preserve that boundary.
    a=inputs.loc[inputs.permaticker.eq(199059)].copy();a['date']=pd.to_datetime(a.date)
    gap=a.loc[a.date.ne(pd.Timestamp('2020-08-25'))]
    g=calculate(gap,['202009','202010'],cal,exceptions);normal=calculate(a,['202009','202010'],cal,exceptions)
    checks['true_gap_and_22_point_reset']=g['reason'][0,5]==1 and g['reason'][1,5]==0 and g['raw'][1,5]==normal['raw'][1,5]
    bad=a.copy();bad.loc[bad.date.eq(pd.Timestamp('2020-03-31')),'closeadj']=np.nan
    out=calculate(bad,['202009'],cal,exceptions)
    checks['invalid_existing_endpoint_not_zero_filled']=out['reason'][0,0]==2
    z=a.copy();z.loc[z.date.dt.to_period('M').eq(pd.Period('2020-07')),'volume']=0.
    checks['zero_volume_log_domain']=calculate(z,['202009'],cal,exceptions)['reason'][0,4]==5
    ties=pd.Series([1.,1.,3.,np.nan]).rank(method='average',pct=True)
    checks['average_tie_percentile_contract']=np.allclose(ties.iloc[:3],[.5,.5,1.]) and pd.isna(ties.iloc[3])
    put('optimized_case_comparison.json',results)
    put('kernel_validation.json',{'status':'PASS' if all(checks.values()) else 'ISSUES','checks':checks,
                                  'code':code_hashes(),'config_sha256':sha(OUT/'config.json'),
                                  'reference':'frozen next_batch_numeric_v1 plus controller independent acceptance;not self-comparison'})
    assert all(checks.values()),checks
    print('OPTIMIZED VALIDATION PASS',len(results),'accepted cases',flush=True)


def run():
    config=read(OUT/'config.json');check_bindings(config)
    accepted=read(OUT/'kernel_validation.json')
    assert accepted['status']=='PASS' and accepted['code']==code_hashes() and accepted['config_sha256']==sha(OUT/'config.json')
    cal=calendar(config);keys=pq.read_table(OUT/'eligible_keys.parquet').to_pandas();exceptions=read(config['rights_exceptions'])
    (OUT/'checkpoints').mkdir(exist_ok=True)
    receipts=[];binding=sha(OUT/'config.json')
    put('progress.json',{'status':'RUNNING','started_at':stamp(),'completed_buckets':0,'total_buckets':64})
    for bucket in range(64):
        selected=keys.loc[keys.permaticker.mod(64).eq(bucket)]
        dest=OUT/f'checkpoints/bucket_{bucket:02d}.npz';recfile=OUT/f'checkpoints/bucket_{bucket:02d}.json'
        if dest.exists() and recfile.exists():
            rec=read(recfile);assert rec['config_sha256']==binding and sha(dest)==rec['sha256']
            receipts.append(rec);continue
        path=STORE/f'bucket_{bucket:02d}.parquet'
        pids=selected.permaticker.unique().tolist()
        frame=pq.read_table(path,columns=COLS,filters=[('permaticker','in',pids)]).to_pandas()
        groups={int(pid):r for pid,r in frame.groupby('permaticker',sort=False)}
        n=len(selected);values={k:np.full((n,6),NAT,dtype=np.int64) for k in ['latest','start','end']}
        values.update(raw=np.full((n,6),np.nan),reason=np.ones((n,6),dtype=np.uint8))
        local=selected.reset_index(drop=True)
        for pid,target in local.groupby('permaticker',sort=False):
            data=groups.get(int(pid),pd.DataFrame())
            got=calculate(data,target.score_month.tolist(),cal,exceptions)
            at=target.index.to_numpy()
            for k in values:values[k][at]=got[k]
        with dest.with_suffix('.tmp').open('wb') as f:np.savez_compressed(f,key_index=selected.key_index.to_numpy(),**values)
        dest.with_suffix('.tmp').replace(dest)
        rec={'bucket':bucket,'config_sha256':binding,'sha256':sha(dest),'qualified_rows':n,
             'native_classes':len(pids),'daily_rows_read':len(frame),'bucket_read_calls':1,'source_path':str(path),
             'columns':COLS,'completed_at':stamp()}
        put(str(recfile.relative_to(OUT)),rec);receipts.append(rec)
        put('progress.json',{'status':'RUNNING','completed_buckets':len(receipts),'total_buckets':64,
                              'eligible_keys_completed':sum(r['qualified_rows'] for r in receipts),'updated_at':stamp()})
        print('BUCKET',bucket,'PASS',n,'eligible keys',len(frame),'daily rows',flush=True)
    put('bucket_read_receipts.json',receipts)
    finalize(config,keys,cal,receipts)


def finalize(config,keys,cal,receipts):
    n=len(keys);arrays={k:np.full((n,6),NAT,dtype=np.int64) for k in ['latest','start','end']}
    arrays.update(raw=np.full((n,6),np.nan),reason=np.ones((n,6),dtype=np.uint8))
    covered=np.zeros(n,dtype=np.uint8)
    for bucket in range(64):
        with np.load(OUT/f'checkpoints/bucket_{bucket:02d}.npz') as z:
            idx=z['key_index'];covered[idx]+=1
            for k in arrays:arrays[k][idx]=z[k]
    assert (covered==1).all()
    (OUT/'features').mkdir(exist_ok=True)
    coverage=[];files=[];rank_checks=0;total=0
    for month,kk in keys.groupby('score_month',sort=True):
        ix=kk.key_index.to_numpy();t=cal.month_ids([month])[0];signal=cal.score[t]
        parts=[]
        for spec in config['specs']:
            u=UNITS.index(spec['execution_unit']);r=arrays['raw'][ix,u];reason=arrays['reason'][ix,u]
            valid=reason==0;sign=spec['direction']['sign']
            assert np.array_equal(valid,np.isfinite(r))
            assert (arrays['latest'][ix,u][valid]<=signal).all() and (arrays['latest'][ix,u][valid]!=NAT).all()
            oriented=np.full(len(kk),np.nan) if sign is None else r*sign
            score=pd.Series(oriented).rank(method='average',pct=True).to_numpy()
            if sign is not None and valid.any():
                vals=oriented[valid];unique,inverse,count=np.unique(vals,return_inverse=True,return_counts=True)
                low=np.cumsum(count)-count+1;manual=(low+(count-1)/2)/len(vals)
                assert np.allclose(score[valid],manual[inverse],rtol=0,atol=1e-15)
                rank_checks+=1
            if sign is None:assert np.isnan(oriented).all() and np.isnan(score).all()
            d=pd.DataFrame({'period_id':str(month),'security_id':kk.security_id.to_numpy(),'permaticker':kk.permaticker.to_numpy(),
                             'source_id':spec['source_id'],'factor_id':spec['source_id'],'definition_version':spec['definition_version'],
                             'execution_unit':spec['execution_unit'],'snapshot_id':config['snapshot_id'],
                             'clock_group':'LAGGED_MONTH_END_PLUS1S','source_representation':'raw','eligible':True,
                             'raw_value':r,'direction':sign,'oriented_value':oriented,'score':score,
                             'quality_status':np.where(valid,'valid','excluded'),
                             'exclusion_reason':[REASONS[int(x)] for x in reason],
                             'signal_available_at':pd.Timestamp(signal,tz='UTC'),
                             'latest_input_available_at':pd.to_datetime(arrays['latest'][ix,u],utc=True),
                             'input_start':pd.to_datetime(arrays['start'][ix,u]),'input_end':pd.to_datetime(arrays['end'][ix,u]),
                             'output_unit':spec['output_unit'],'label_join_performed':False})
            parts.append(d)
            counts={REASONS[int(k)]:int(v) for k,v in zip(*np.unique(reason,return_counts=True)) if k!=0}
            coverage.append({'period_id':str(month),'source_id':spec['source_id'],'eligible':len(kk),'numeric_valid':int(valid.sum()),
                             'numeric_excluded':int((~valid).sum()),'percentile_scored':int(np.isfinite(score).sum()),
                             'raw_only':sign is None,'exclusion_counts':json.dumps(counts,ensure_ascii=False)})
        output=pd.concat(parts,ignore_index=True)
        assert len(output)==len(kk)*7 and not output.duplicated(['period_id','security_id','source_id','definition_version','snapshot_id']).any()
        path=OUT/f'features/period_{month}.parquet';output.to_parquet(path,index=False)
        files.append({'period_id':str(month),'path':str(path),'rows':len(output),'sha256':sha(path)})
        total+=len(output)
    pd.DataFrame(coverage).to_csv(OUT/'coverage.csv',index=False)
    assert total==n*7==3429174 and len(files)==192
    # Alias values and directions must match by construction,but retain source rows.
    assert sum(r['qualified_rows'] for r in receipts)==n and len(receipts)==64
    assert all(sha(p)==h for p,h in config['frozen_A_files'].items())
    check_bindings(config)
    put('consumer_interface.json',{'status':'COMPLETE_READ_ONLY_PURE_FEATURES','files':files,'output_key':config['output_key'],
                                  'filter':'read any selected period parquet,filter source_id;no need read all partitions',
                                  'universe_source':config['canonical_entry'],'eligibility':config['eligibility'],
                                  'snapshot_id':config['snapshot_id'],'config_sha256':sha(OUT/'config.json'),
                                  'STDDEV':'raw only,score null','wait_delayed':config['wait_delayed'],
                                  'labels':'not generated or joined','research_effects':'not evaluated',
                                  'complete_row_contract':'all eligible keys x7 sourceIDs,including missing features with reasons;no future-label deletion'})
    put('validation_result.json',{'status':'PASS_FULL_PURE_FEATURES_AND_SCORES','eligible_keys':n,'feature_rows':total,'source_ids':7,'compute_units':6,
                                  'periods':192,'classes':int(keys.permaticker.nunique()),'buckets':64,'bucket_read_calls':sum(r['bucket_read_calls'] for r in receipts),
                                  'daily_rows_projected':sum(r['daily_rows_read'] for r in receipts),'original_stocks_scans':0,
                                  'independent_rank_checks':rank_checks,'optimized_case_validation':read(OUT/'kernel_validation.json'),
                                  'checks':{'one_checkpoint_per_key':True,'one_bucket_read_per_bucket':True,'valid_times_not_future':True,
                                            'output_keys_unique':True,'all_eligible_source_keys_retained':True,'average_tie_ranks_independent':True,
                                            'STDDEV_no_orientation_or_score':True,'frozen_inputs_unchanged':True,'no_outcomes_read_or_produced':True},
                                  'limits':'conditional historical qualification and feature arithmetic only;not efficacy/labels/tradability'})
    put('progress.json',{'status':'COMPLETE','completed_buckets':64,'feature_rows':total,'completed_at':stamp()})
    print('COMPLETE',total,'feature rows;',rank_checks,'independent rank checks',flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('action',choices=['preflight','validate','run'])
    action=parser.parse_args().action
    {'preflight':preflight,'validate':validate,'run':run}[action]()
