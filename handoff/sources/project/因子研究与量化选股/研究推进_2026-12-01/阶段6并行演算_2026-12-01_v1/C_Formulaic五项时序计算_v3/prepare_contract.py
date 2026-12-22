from pathlib import Path
from datetime import datetime,timezone
import json,sys,hashlib,importlib.util,csv
sys.dont_write_bytecode=True
import pandas as pd,pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parents[1];BOARD=P.parent;CTL=BOARD/'中控/新中控接手_2026-12-01';CACHE=H.parent/'C_全命名空间2020共享行情缓存_v1'
IDS=['FORMULAIC101:'+x for x in ['006','023','026','053','054']]
def ref(p):p=Path(p);return {'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
p=P/'阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py';s=importlib.util.spec_from_file_location('fixed_specs',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);specs=[x for x in m.effective_specs()if x['source_id']in IDS];assert len(specs)==5
cal=pd.read_csv(CACHE/'calendar.csv');cal=cal.tail(20);assert cal.session_date.iloc[-1]=='2020-12-31';dates=cal.session_date.tolist();cal.to_csv(H/'calendar20.csv',index=False)
U=P/'C_程序规则/delayed_universe_v1';sys.path.insert(0,str(U));from universe import HistoricalUniverse
u=HistoricalUniverse();unit=[]
endpoint=json.loads((H.parent/'C_Formulaic033全池计算_v1/expected_pool.json').read_text())['native_ids']
assert len(endpoint)==2590
old_schedule=json.loads((H.parent/'C_横截面时序组合计算_v2/pool_schedule.json').read_text())
meta=old_schedule['pools']['2020-12-31']['metadata']
pools={day:{'eligible_native_ids':endpoint,'count':2590,'metadata':meta,'meaning':'ENDPOINT_KEYS_ONLY_NO_INTERMEDIATE_CS_RANK'} for day in dates}
for native in endpoint:
 master=u.by_id['SHARADAR:'+str(native)];seps=[x for x in u.life[master['ticker']]['common_unit_separation_dates'].split(';')if x]
 for day in dates:
  bad_unit=native in u.unit_perms;pre_common=bool(seps and day<min(seps));left,right=u.resolve_clock(day)[3:]
  unit.append({'native_security_id':native,'date':day,'common_input_unit_ready':not(bad_unit or pre_common),'reason':'EXPLICIT_UNIT_CLASS'if bad_unit else'BEFORE_EXPLICIT_COMMON_UNIT_SEPARATION'if pre_common else'NO_KNOWN_UNIT_CONFLICT','transition_adjacent_session_uncertainty':any(left<=e['date']<=right for e in u.events[master['ticker']])})
pq.write_table(pa.Table.from_pylist(unit),H/'input_unit_scaffold.parquet',compression='zstd')
(H/'pool_schedule.json').write_text(json.dumps({'date_order':dates,'pools':pools,'namespace':21052,'endpoint_pool':2590,'rule':'No cross-sectional operator in these five formulas; repeated endpoint keys are raw per-native lookback requests, not reconstructed historical eligible pools.'},ensure_ascii=False,indent=2)+'\n')
assert pools['2020-12-31']['count']==2590
c={'status':'FROZEN_BEFORE_REAL_COMPONENTS','source_ids':IDS,'specs':specs,'source_specs_reader':ref(P/'阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py'),'cache_receipt':ref(CTL/'2020全命名空间共享行情缓存中控验收_v1.json'),'cache_delivery':ref(CACHE/'delivery_manifest.json'),'cache_input_manifest':ref(CACHE/'input_manifest.json'),'cache_unit_contract':ref(CACHE/'unit_and_time_contract.json'),'cache_root':str(CACHE),'calendar':ref(H/'calendar20.csv'),'pool_schedule':ref(H/'pool_schedule.json'),'input_unit_scaffold':ref(H/'input_unit_scaffold.parquet'),'v2_guard':ref(H.parent/'C_Qlib_Formulaic计算实现_v2/dispatcher.py'),'time_policy':{'source_dates':dates,'endpoint':'2020-12-31','signal':'2021-01-04T21:00:00+00:00','input_frequency':'daily','score_frequency':'daily','nested_rank':'none; endpoint2590 only; raw same-native complete calendar slots, no historical venue filtering','raw_lookback':'raw same-native price/volume does not require earlierNasdaq membership, but known pre-common-unit days invalid; historicalCSrank only defined for thatdayeligible members'},'operator_profile':{'version':'PROJECT_FORMULAIC_5_TS_FULLWINDOW_EXACTPOWER_V1','rank':'exact Fraction scalar values; mean ordinal ties /Nvalid, fullpool retained; stdrank order via exact variance monotonic proxy, sqrt displayed as diagnostic','ts_rank':'fullN finite window, exact average ordinal /N; no Qlib min1 default','delay_delta':'integer trading-session positions, nofill, inclusive current for windows','ts_min_max':'complete finite window N only','stddev':'sample ddof1, exact Fraction variance then sqrt; zero std valid for rank, not forcedNULL','covariance':'sample ddof1, completeN finite pairs only; zero covariance valid','correlation':'Pearson centered/scaled fsum, completeN finite pairs only; exact zero variance ->NULL, no arbitrary nearzero epsilon','conditional':'source branch unchanged; missing condition/window ->NULL, no bool-NaN false imputation','raw_precision':'Fraction from observedbinary64; exact ratio/difference/rank/cov product until final output; final Pearsonfloat separate','tol':{'atol':1e-12,'rtol':1e-10,'rank_nodes':'exact rational output comparison'},'scope':'PROJECT conventions not uniquely specified by source paper, no author-default claim'},'local_windows':{'006':10,'023':20,'026':11,'053':10,'054':1},'resource':{'total_RSS':1024**3,'active_data':128*1024**2,'cache_rows_upper':1478286,'expected_endpoint_rows':5*2590,'source_quote_reads':0},'independent_oracle':'bounded source AST interpreter for exact7 formulas; independent pairwise/bisection rank and exact covariance/Decimal100Pearson, no production functions; not a general source fallback','held_scope':'all other C81 families/variants and unresolved Formulaic conventions remain as before; no IC/effects/labels/weight'}
c['operator_profile']['integer_power']='Exact Fraction integer fifth power; no IEEE overflow shortcut, zero denominator NULL'
c['independent_oracle']='separate bounded source AST, Fraction integer power and Decimal100 Pearson; no production imports'
(H/'contract.json').write_text(json.dumps(c,ensure_ascii=False,indent=2)+'\n')
print('prepared5 metadata only',len(unit),'unitcells',dates[0],dates[-1])
