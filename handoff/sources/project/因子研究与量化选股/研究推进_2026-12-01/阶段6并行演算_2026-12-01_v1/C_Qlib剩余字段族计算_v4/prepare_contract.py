from pathlib import Path
import json,hashlib,sys,importlib.util
sys.dont_write_bytecode=True
import pandas as pd
H=Path(__file__).resolve().parent;P=H.parents[1];CTL=P.parent/'中控/新中控接手_2026-12-01'
def ref(p):p=Path(p);return {'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
inv=json.loads((H.parent/'C_Qlib_Formulaic接入设计_v1/scope_inventory_81.json').read_text());prior=json.loads((H.parent/'C_共享时序算子扩展_v3/contract.json').read_text());done={x['source_id']for x in prior['qlib_variants']}|{'QLIB::KMID'};families=[x for x in inv if x['source_id'].startswith('QLIB')and x['source_id']not in done];assert len(families)==26
variants=[]
for f in families:
 for i,v in enumerate(f['exact_formula']):variants.append({'source_id':f['source_id'],'source_version':f['source_version'],'variant_key':v['source_family']+':'+v['column']+':'+str(i),'source_variant':v,'fields':f['required_fields'],'local_gates':f['local_gates']})
assert len(variants)==318
receipt=CTL/'共享OHLCV真实输入中控验收_v1.json';r=json.loads(receipt.read_text());assert r['status']=='CONTROLLER_ACCEPT_SHARED_OHLCV_FIXED3_REAL_INPUT';cache=Path(r['packet']['path']).parent;cal=pd.read_csv(cache/'expected_sessions.csv');cal=cal.loc[cal.session_date.between('2020-01-02','2020-12-31')];assert len(cal)==253;cal.to_csv(H/'calendar253.csv',index=False)
# Known unit conflicts only; no invented IPO dates or extra historical-venue requirement.
U=P/'C_程序规则/delayed_universe_v1';sys.path.insert(0,str(U));from universe import HistoricalUniverse
u=HistoricalUniverse();units=[]
for native in [107345,108317,108939]:
 master=u.by_id['SHARADAR:'+str(native)];life=u.life[master['ticker']];sep=[d for d in life['common_unit_separation_dates'].split(';')if d]
 for day in cal.session_date:
  ready=native not in u.unit_perms and(not sep or day>=min(sep));units.append({'native_security_id':native,'date':day,'known_ordinary_unit_ready':ready,'source_unit_separation_dates':sep,'strict_known_at_proven':False})
(H/'unit_metadata.json').write_text(json.dumps(units,ensure_ascii=False,indent=2)+'\n')
c={'status':'FROZEN_BEFORE_REAL_Q26','source_ids':[f['source_id']for f in families],'families':26,'variants':variants,'variant_count':318,'native_ids':[107345,108317,108939],'endpoint':'2020-12-31','signal':'2021-01-04T21:00:00+00:00','input_frequency':'daily','score_frequency':'daily','source_window':'full253calendar2020 prefix, not compressed finite observations; source rolling minperiods1 preserved','parameters':'exact source default variants per formula/column/sourcefamily, no prefix fallback','receipt':ref(receipt),'packet':r['packet'],'calendar':ref(H/'calendar253.csv'),'unit_metadata':ref(H/'unit_metadata.json'),'source_packet_read_result':{'path':r['read_result'],'sha256':r['read_result_sha256']},'guard':ref(H.parent/'C_Qlib_Formulaic计算实现_v2/dispatcher.py'),'reuse_native_math':ref(H.parent/'C_共享时序算子扩展_v3/kernels.py'),'reuse_oracle_utilities':ref(H.parent/'C_共享时序算子扩展_v3/oracle.py'),'source_profile':{'min_periods':'native rolling1, sample std ddof1, original eps1e-12 unchanged','index_extrema':'pinned native NumPy argmax/argmin first NaN behavior when window has some finite values; allNaN→NULL via rolling min1. Source-conformance numeric alone is not clean-data permission','Corr':'pinned nearzero stdmask atol2e-5, fullslot rolling finite pairs min2; inf inputs treatedmissing by nativepandas rolling','missing':'actual absent values NaN with flags; noffill, no sourceBoolFalse replaced by extra invalid values','tolerance':{'atol':1e-12,'rtol':1e-10,'no widening':True},'native_diagnostic_vs_project':'native library defects if proven isolated; stable project lane explicit, not silently source-equivalent'},'scope':'954 fixed native/variant endpoints only, not allhistory/allfamilies efficacy','resource':{'total_RSS':1024**3,'active_data':128*1024**2,'outputs':954,'source_quotes_new_reads':0,'source_packet_decode_rows_upper':17367}}
(H/'contract.json').write_text(json.dumps(c,ensure_ascii=False,indent=2)+'\n');print('Q26 contract318 variants fixed,3IDs×253 slots,pricebody0')
