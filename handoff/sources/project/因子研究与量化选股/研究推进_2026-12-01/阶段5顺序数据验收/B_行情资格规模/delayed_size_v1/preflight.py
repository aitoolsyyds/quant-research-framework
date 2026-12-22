"""Prove incremental dates and necessary projected IO before building delayed snapshot ME."""
import hashlib,json,sys,datetime
from pathlib import Path
import numpy as np,pandas as pd,pyarrow.parquet as pq
sys.dont_write_bytecode=True
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');BOARD=ROOT/'因子研究与量化选股';OLD=BOARD/'研究推进_2026-12-01/B_数据适配/full_vendor_size_v1';C=BOARD/'研究推进_2026-12-01/C_程序规则/delayed_universe_v1';OUT=Path(__file__).resolve().parent
ENTRY=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'
def read(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(name,value):
 p=OUT/name;tmp=p.with_suffix(p.suffix+'.tmp');tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n');tmp.replace(p)
def event(action,result,evidence):
 with (OUT/'operations.jsonl').open('a') as f:f.write(json.dumps({'time':datetime.datetime.now(datetime.timezone.utc).isoformat(),'actor':'B5-delayed-size','action':action,'result':result,'evidence':evidence},ensure_ascii=False)+'\n')
def inputs():
 e=read(ENTRY);keys=pd.read_parquet(C/'eligible_keys.parquet');keys['score_month']=keys.period_id.astype('int64');keys['score_at']=pd.to_datetime(keys.decision_at,utc=True).dt.as_unit('ns');keys=keys.sort_values(['score_month','permaticker']).reset_index(drop=True)
 cal=pd.read_csv(e['calendar']['path']);cal.session_date=pd.to_datetime(cal.session_date);cal['close_at']=pd.to_datetime(cal['close'],utc=True).dt.as_unit('ns');return e,keys,cal

def main():
 if (OUT/'run_manifest.json').exists() and read(OUT/'run_manifest.json')['status']!='INCOMPLETE_PREFLIGHT_ONLY':raise RuntimeError('Preserve existing extraction state;do not reset preflight')
 e,keys,cal=inputs();vm=read(OLD/'run_manifest.json');assert vm['status']=='COMPLETE' and vm['data_complete'];source=Path(vm['source']['path']);pf=pq.ParquetFile(source)
 oldkeys=pd.read_parquet(OLD/'target_keys.parquet');oldids=np.sort(oldkeys.permaticker.unique());newids=np.sort(keys.permaticker.unique());assert set(newids)<=set(oldids)
 assert len(keys)==489677 and len(newids)==6075 and not keys.duplicated(['security_id','score_month']).any()
 assert keys.security_id.eq('SHARADAR:'+keys.permaticker.astype(str)).all()
 master=pd.read_csv(e['datasets']['security_master'],keep_default_na=False,dtype={'permaticker':'int64'});assert master.ticker.is_unique and master.permaticker.is_unique and 'NA' in set(master.ticker)
 oldclock=oldkeys.groupby('score_month').score_at.first();newclock=keys.groupby('score_month').score_at.first();assert len(newclock)==192
 availability=cal.close_at.shift(-1);records=[]
 for month,new in newclock.items():
  before=pd.Timestamp(oldclock.loc[month]);mask=availability.gt(before)&availability.le(new);extra=cal.loc[mask,['session_date','close_at']]
  dates=extra.session_date.dt.strftime('%Y-%m-%d').tolist();assert len(dates)==1
  assert new==availability.loc[mask].iloc[0]+pd.Timedelta(seconds=1)
  records.append({'score_month':int(month),'canonical_score_at':before.isoformat(),'delayed_score_at':new.isoformat(),'new_source_dates':dates,'new_source_available_at':availability.loc[mask].iloc[0].isoformat(),'eligible_keys':int(keys.score_month.eq(month).sum())})
 policy={'version':'delayed-vendor-snapshot-size-v1','declared_before_build':True,'field':'vendor_reported_marketcap_snapshot_USD','purpose':'vendor snapshot size diagnostics only','source_unit':'USD millions','output_unit':'USD','conversion_factor':1000000,'maximum_age_sessions':10,'maximum_age_inclusive':True,'availability':'first strictly-next exchange session actual close;not measured delivery','selection':'latest available<=delayed score,then positive finite/age<=10;invalid latest never fallback','snapshot_id':vm['snapshot_id'],'identity':'exact frozen ticker->native permaticker lookup,NA literal retained;no guessed historical aliases','no_strict_vintage_or_exact_class_company_ME':True,'industry':'null UNKNOWN_HISTORICAL_INDUSTRY','prior_source_baseline':'carry old per-native canonical interval checkpoint at orbefore same month;all6075target IDs subset old6077','increment':'only192 new source dates andactual eligible(period,native)keys;never original canonical output as delayed answer','source_projection':['ticker','date','lastupdated','marketcap'],'row_group_resume':'atomic part andreceipt hash;resume only exact code/policy/source/target bindings;incomplete untilallgroups/panelchecks','no_factor_or_effect_work':True}
 put('policy.json',policy);put('clock_delta_proof.json',{'status':'PASS','calendar':e['calendar'],'periods':records,'period_count':192,'unique_added_source_dates':192,'new_ever_native_ids':0,'delayed_target_ids':6075,'old_checkpoint_target_ids':6077,'actual_delayed_keys':489677,'proof':'next-session-close policy makes exactlycanonical monthend source date newly available perperiod;all older dates arecovered byoldcheckpoint;alllaterdates unavailable'})
 keys.to_parquet(OUT/'target_keys.parquet',index=False,compression='zstd');pd.testing.assert_frame_equal(keys,pd.read_parquet(OUT/'target_keys.parquet'))
 paths=[ENTRY,C/'eligible_keys.parquet',C/'clock_schedule.json',C/'input_interface.json',OLD/'run_manifest.json',OLD/'latest_interval_checkpoint.parquet',OLD/'target_keys.parquet',Path(e['datasets']['security_master']),Path(e['calendar']['path'])]
 assert sha(OLD/'latest_interval_checkpoint.parquet')==vm['checkpoint_sha256']
 bindings={str(p):{'sha256':sha(p),'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns} for p in paths}
 fields=policy['source_projection'];rg=[];offset=0
 extra_dates=[r['new_source_dates'][0] for r in records]
 for i in range(pf.num_row_groups):
  group=pf.metadata.row_group(i);st=group.column(pf.schema_arrow.get_field_index('date')).statistics
  possible=not st or not st.has_min_max or any(st.min<=day<=st.max for day in extra_dates)
  projected=sum(group.column(pf.schema_arrow.get_field_index(c)).total_compressed_size for c in fields)
  rg.append({'row_group':i,'start_ordinal':offset,'rows':group.num_rows,'needed_by_date_stats':possible,'projected_compressed_bytes':projected});offset+=group.num_rows
 assert (source.stat().st_size,source.stat().st_mtime_ns)==(vm['source']['bytes'],vm['source']['mtime_ns'])
 put('preflight.json',{'status':'PASS_READY_FOR_ONE_INCREMENT_EXTRACTION','scope':'stage5 only;old B5/frozen outputs untouched','source':vm['source'],'target_rows':len(keys),'target_sha256':sha(OUT/'target_keys.parquet'),'policy_sha256':sha(OUT/'policy.json'),'frozen_inputs':bindings,'row_groups':rg,'necessary_groups':sum(x['needed_by_date_stats'] for x in rg),'projected_compressed_bytes':sum(x['projected_compressed_bytes'] for x in rg if x['needed_by_date_stats']),'IO_reason':'oldcheckpoint discards intervening source values;cannot produce delayed newest values fromit. Allrowgroups have wide mixeddate statistics so four-column projection once isnecessary;retainonlytarget newdates,notfullwarehouse','raw_source_full_hash_not_run':True})
 put('run_manifest.json',{'version':policy['version'],'status':'INCOMPLETE_PREFLIGHT_ONLY','data_complete':False,'source_scan_complete':False,'preflight_sha256':sha(OUT/'preflight.json')})
 event('preflight and incremental-date proof','PASS_READY','preflight.json;clock_delta_proof.json');print(json.dumps({'keys':len(keys),'ids':len(newids),'new_dates':192,'necessary_row_groups':sum(x['needed_by_date_stats'] for x in rg),'projection_bytes':sum(x['projected_compressed_bytes'] for x in rg if x['needed_by_date_stats'])}))
if __name__=='__main__':main()
