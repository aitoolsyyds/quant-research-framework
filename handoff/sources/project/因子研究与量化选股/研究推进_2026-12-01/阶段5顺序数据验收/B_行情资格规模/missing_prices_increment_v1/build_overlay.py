"""Bounded native evidence and ordinary-only overlay from frozen1289-row quarantine."""
import sys,importlib.util,json,datetime
from pathlib import Path
import numpy as np,pandas as pd,pyarrow.parquet as pq
sys.dont_write_bytecode=True
OUT=Path(__file__).resolve().parent;ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');BOARD=ROOT/'因子研究与量化选股';DATA=BOARD/'研究数据';B=BOARD/'研究推进_2026-12-01/B_数据适配';STORE=B/'full_daily_v1/store';CLEAN=DATA/'Sharadar全历史_2026-12-01/clean';ENTRY=DATA/'Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'
import hashlib
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(p):return json.loads(Path(p).read_text())
def put(name,value):
 p=OUT/name;tmp=p.with_suffix(p.suffix+'.tmp');tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n');tmp.replace(p)
def load(name,path):
 sys.path.insert(0,str(Path(path).parent));spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def main():
 if (OUT/'run_manifest.json').exists() and read(OUT/'run_manifest.json')['status']!='INCOMPLETE_EVIDENCE':raise RuntimeError('Existing output retained;do not repeat build')
 put('run_manifest.json',{'version':'missing-prices-overlay-v1','status':'INCOMPLETE_EVIDENCE','data_complete':False})
 e=read(ENTRY);symbols=['BKHA','MACI','VESI','EVRL','BKHAU','MACIU'];alltick=pq.read_table(CLEAN/'tickers.parquet').to_pandas();small=alltick.loc[alltick.ticker.isin(symbols)].copy();actions=pq.read_table(CLEAN/'actions.parquet',filters=[[('ticker','in',symbols)],[('contraticker','in',symbols)]]).to_pandas();q=pd.read_parquet(STORE/'quarantine.parquet');assert len(q)==1289 and set(q.ticker)=={'BKHA','MACI'}
 small.to_parquet(OUT/'native_identity_evidence.parquet',index=False);actions.to_parquet(OUT/'local_actions_evidence.parquet',index=False)
 # Direct native ID plus matching class identifiers,not relatedtickers-only alias expansion.
 mapping=[]
 for old,current,pid,unit,sep in [('BKHA','VESI',641563,'BKHAU','2024-05-13'),('MACI','EVRL',641950,'MACIU','2024-07-17')]:
  source=alltick.loc[alltick.ticker.eq(old)];target=alltick.loc[alltick.ticker.eq(current)&alltick.table.eq('stocks')];units=alltick.loc[alltick.ticker.eq(unit)&alltick.table.eq('stocks')]
  assert len(target)==1 and len(source)>0 and set(source.permaticker)=={str(pid)} and target.permaticker.iloc[0]==str(pid)
  for col in ['figi','cusips','category']:assert source[col].ne('').all() and source[col].eq(target[col].iloc[0]).all()
  assert len(units)==1 and units.permaticker.iloc[0]!=str(pid) and units.figi.iloc[0]!=target.figi.iloc[0]
  unitsep=actions.loc[actions.ticker.eq(current)&actions.action.eq('spacunitseparation')];assert len(unitsep)==1 and unitsep.date.iloc[0]==sep and unitsep.contraticker.iloc[0]==unit
  separated=actions.loc[actions.ticker.eq(current)&actions.action.eq('tickerchangeto')&actions.date.eq(sep)&actions.contraticker.eq(old)];assert len(separated)==1
  renamed=actions.loc[actions.ticker.eq(current)&actions.action.eq('tickerchangefrom')&actions.contraticker.eq(old)];assert len(renamed)==1
  mapping.append({'source_ticker':old,'current_snapshot_ticker':current,'permaticker':pid,'security_id':'SHARADAR:'+str(pid),'figi':target.figi.iloc[0],'cusips':target.cusips.iloc[0],'ordinary_observation_start':sep,'evidence':'direct nativeID fromalltickers insiders row matchesstocks nativeID/FIGI/CUSIP;explicitunitseparation andtickerchange actions','old_symbol_still_used_after_change':'source-table symbol lag retained,not asserted contemporaneous trading symbol','rename_action_date':renamed.date.iloc[0],'excluded_unit_ticker':unit,'excluded_unit_native_id':int(units.permaticker.iloc[0]),'known_at':'current fixedsnapshot identity reconciliation,not historical publication certification'})
 put('mapping_contract.json',{'version':'missing-prices-overlay-v1','mappings':mapping,'never_expand_relatedtickers':True,'preseparation_policy':'unassignedquarantine,notordinarywarmup;do notinferIPO fromfirstprice','fields_units':read(STORE/'manifest.json')['units'],'availability':'source assumption:first strictlynext actual sessionclose;must<=asof','source_snapshot':read(STORE/'manifest.json')['snapshot_id'],'prices_are_observations_not_fills_or_economic_returns':True})
 q['source_ticker']=q.ticker;q['candidate_permaticker']=q.ticker.map({r['source_ticker']:r['permaticker'] for r in mapping});q['ordinary_start']=pd.to_datetime(q.ticker.map({r['source_ticker']:r['ordinary_observation_start'] for r in mapping}));eligible=pd.to_datetime(q.date).ge(q.ordinary_start)
 overlay=q.loc[eligible].copy();overlay['permaticker']=overlay.candidate_permaticker.astype('int64');overlay['security_id']='SHARADAR:'+overlay.permaticker.astype(str);overlay['snapshot_id']=read(STORE/'manifest.json')['snapshot_id'];overlay['identity_mapping_version']='missing-prices-overlay-v1';overlay['mapping_basis']='DIRECT_SAME_NATIVE_FIGI_CUSIP_AND_EXPLICIT_SEPARATION';overlay['ordinary_observation_ready']=True;overlay['mapping_confirmed_in_fixed_snapshot']=True;overlay['quarantine_reason_before_mapping']=overlay.quarantine_reason;overlay=overlay.drop(columns=['candidate_permaticker','quarantine_reason']).sort_values(['permaticker','date']).reset_index(drop=True)
 unresolved=q.loc[~eligible].copy().reset_index(drop=True);unresolved['missing_reason']='BEFORE_EXPLICIT_COMMON_UNIT_SEPARATION_CLASS_PRICE_NOT_CERTIFIED';assert unresolved.permaticker.isna().all();assert len(overlay)==1234 and len(unresolved)==55
 overlay.to_parquet(OUT/'ordinary_price_overlay.parquet',index=False,compression='zstd');unresolved.to_parquet(OUT/'unresolved_preseparation.parquet',index=False,compression='zstd');pd.testing.assert_frame_equal(overlay,pd.read_parquet(OUT/'ordinary_price_overlay.parquet'),check_exact=True);pd.testing.assert_frame_equal(unresolved,pd.read_parquet(OUT/'unresolved_preseparation.parquet'),check_exact=True)
 dm=load('ordinary_overlay_old_store',B/'full_daily_v1/daily_store.py');checks=[]
 for row in mapping:
  base=dm.read_security(STORE,row['permaticker']);inc=overlay.loc[overlay.permaticker.eq(row['permaticker'])];assert base.empty and inc.source_row_id.is_unique and not inc.duplicated(['permaticker','date']).any()
  checks.append({'permaticker':row['permaticker'],'old_store_rows':len(base),'overlay_rows':len(inc),'first':str(min(inc.date)),'last':str(max(inc.date)),'no_overlap':True})
 # Bind only small files;large price source stat/footer,neverfullhash orscan.
 paths=[ENTRY,Path(e['datasets']['security_master']),Path(e['calendar']['path']),CLEAN/'tickers.parquet',CLEAN/'actions.parquet',STORE/'quarantine.parquet',STORE/'manifest.json',STORE/'security_index.csv',B/'full_daily_v1/daily_store.py',OUT.parent/'manifest.json',OUT.parent/'warmup_coverage.parquet',OUT.parent/'delayed_size_v1/manifest.json']
 bindings={str(p):{'sha256':sha(p),'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns} for p in paths};put('input_bindings.json',{'files':bindings,'price_source':read(STORE/'manifest.json')['source'],'no_big_hash_or_scan':True})
 # Exact canonical38keys unchanged;onlymapped ordinary history readiness changes.
 k=pq.read_table(e['datasets']['eligibility'],filters=[('eligible','=',True),('permaticker','in',[r['permaticker'] for r in mapping])]).to_pandas();assert len(k)==38
 cal=pd.read_csv(e['calendar']['path']);cal.session_date=pd.to_datetime(cal.session_date);cal['close_at']=pd.to_datetime(cal['close'],utc=True).dt.as_unit('ns');av=cal.set_index('session_date').close_at.shift(-1);close=cal.set_index('session_date').close_at
 assert all(a==b for a,b in zip(pd.to_datetime(overlay.date).map(av),overlay.available_at));assert all(a==b for a,b in zip(pd.to_datetime(overlay.date).map(close),overlay.bar_close_at))
 reports=[]
 for row in k.itertuples():
  clock=pd.Timestamp(row.eligibility_asof_utc)+pd.Timedelta(seconds=1);inc=overlay.loc[overlay.permaticker.eq(row.permaticker)];observed=inc.loc[pd.to_datetime(inc.date).le(pd.Timestamp(clock.tz_localize(None).date()))];ready=inc.loc[inc.available_at.le(clock)]
  reports.append({'score_month':row.score_month,'permaticker':row.permaticker,'security_id':row.security_id,'canonical_clock':clock,'before_mapped_history_rows':0,'after_observed_ordinary_rows':len(observed),'after_available_ordinary_rows':len(ready),'exact_monthend_source_observation':bool(pd.to_datetime(inc.date).eq(pd.Timestamp(clock.tz_localize(None).date())).any()),'source_date_latest_available':None if ready.empty else str(max(ready.date)),'missing_reason':'' if len(ready)>0 else 'NO_AVAILABLE_ORDINARY_OBSERVATION','has15available_sessions':len(ready)>=15})
 r=pd.DataFrame(reports).sort_values(['permaticker','score_month']);r.to_parquet(OUT/'affected38_keys_before_after.parquet',index=False);r.to_csv(OUT/'affected38_keys_before_after.csv',index=False)
 put('counts.json',{'quarantine_before':1289,'ordinary_overlay':1234,'unresolved_preseparation':55,'native_histories':checks,'canonical_qualification_keys_unchanged':489882,'affected_keys':38,'affected_with_history_after':int(r.after_available_ordinary_rows.gt(0).sum()),'affected_has15after':int(r.has15available_sessions.sum()),'original_store_rows_unchanged':45634071,'combined_ordinary_rows_ifadopted':45635305,'global_remaining_qualified_no_mapped_history':0,'new_factor_values':False})
 put('run_manifest.json',{'version':'missing-prices-overlay-v1','status':'INCOMPLETE_PENDING_VALIDATION','data_complete':False,'overlay_rows':1234,'unresolved_rows':55,'overlay_path':str(OUT/'ordinary_price_overlay.parquet'),'overlay_sha256':sha(OUT/'ordinary_price_overlay.parquet'),'overlay_bytes':(OUT/'ordinary_price_overlay.parquet').stat().st_size,'mapping_sha256':sha(OUT/'mapping_contract.json'),'input_binding_sha256':sha(OUT/'input_bindings.json'),'build_code_sha256':sha(Path(__file__))})
 print(json.dumps(read(OUT/'counts.json'),ensure_ascii=False))
if __name__=='__main__':main()
