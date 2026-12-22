from pathlib import Path
from copy import deepcopy
from decimal import Decimal
import api,json,os,sys
from native_fixtures import fixture
H=Path(__file__).resolve().parent;N=H.parent;checks=[]
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=__import__('hashlib').sha256(b).hexdigest())
with api.isolated():f=api.module('_B30_DELTA_REC_FIXTURE',ref(N/'B_递归77共享上下文_v28/fixtures.py'));rec=f.fixture()
q=rec['context']['schedules'][0];rec['context']['schedules']=[dict(q,index=1,period_id=rec['context']['calendar'][1]['date'][:7].replace('-',''),signal_at=rec['context']['calendar'][1]['ready_at'])];R=api.Registry();request=[R.request(s)for s in ['TALIB::EMA','TALIB::MAMA','TALIB::HT_TRENDMODE']];rr,_=api.calculate_supplied(request,lane='NEW80',context_headers={'RECURSIVE77':dict(origin='ARTIFICIAL',dto='B28_DECLARED_PREFIX_RECURSIVE')},load_payload=lambda:{'RECURSIVE77':rec});assert len(rr)==8 and all(r.raw_value is None and r.value_status=='SOURCE_NULL'for r in rr);checks.append('eight_recursive_warmup_NULL_API_rows');assert all(r.value_kind==('integer'if r.source_id=='TALIB::HT_TRENDMODE'else'float')for r in rr);checks.append('declared_integer_float_NULL_preserved')
# Legacy63 goes through untouched accepted B29: one literal candle and tiny output subset on full historicalpool.
with api.isolated():
 legacy=api.base();cfx=legacy.module('_B30_DELTA_CANDLE_FIXTURE',ref(N/'C_蜡烛61共享上下文_v41/fixtures.py'));hfx=legacy.module('_B30_DELTA_HISTORY_FIXTURE',ref(N/'D_历史截面均秩与RD两项共享上下文_v38/artificial_fixtures.py'));candle=cfx.packet(cfx.engulf());history=hfx.fixture('RD')
for q in history['schedules']:q['output_members']=['ARTIFICIAL:1','ARTIFICIAL:2']
oldR=api.Registry63();calls=[oldR.request(s)for s in ['TALIB::CDLENGULFING','OSAP:2026.10:MeanRankRevGrowth']];old,receipt=api.calculate_supplied(calls,lane='NEW63',context_headers={'CANDLE61':dict(origin='ARTIFICIAL',dto='C41_DAILY_OHLC_CANDLES'),'HISTORICAL_CS2':dict(origin='ARTIFICIAL',dto='D38_ARY_HISTORICAL_REFERENCE_COHORTS')},load_payload=lambda:dict(CANDLE61=candle,HISTORICAL_CS2=history));assert len(old)==5;checks.append('legacy63_two_sources_five_rows_actual');assert next(r for r in old if r.source_id=='TALIB::CDLENGULFING').raw_value==100;assert all(type(r.raw_value)is Decimal and r.value_kind=='decimal'for r in old if r.source_id.endswith('MeanRankRevGrowth'));checks.append('legacy_integer_and_Decimal_not_floatized')
# D39 import used to set dont_write_bytecode globally; outer wrapper must restore caller policy.
before=sys.dont_write_bytecode;sys.dont_write_bytecode=False
try:
 native=fixture();q=R.request('OSAP:2026.10:FirmAge');age,_=api.calculate_supplied([q],lane='NEW80',context_headers={'NATIVE3':dict(origin='ARTIFICIAL',dto='D39_NATIVE_MONTHLY_FULL_REFERENCE')},load_payload=lambda:{'NATIVE3':native});assert sys.dont_write_bytecode is False;checks.append('caller_bytecode_flag_restored_false')
finally:sys.dont_write_bytecode=before
p=H/'small_delta_result.json';assert not p.exists();p.write_text(json.dumps(dict(status='PASS_SMALL_RECURSIVE_TYPES_LEGACY63_AND_IMPORT_POLICY_DELTA',PID=os.getpid(),exit_code=0,checks=checks,new80_full_replayed=False,old447_full_replayed=False,recursive_NULL_rows=8,old63_actual_rows=5,REAL=0,new_math_count=0,effects=0),ensure_ascii=False,indent=2)+'\n');print('PASS_SMALL_DELTA',len(checks),os.getpid())
