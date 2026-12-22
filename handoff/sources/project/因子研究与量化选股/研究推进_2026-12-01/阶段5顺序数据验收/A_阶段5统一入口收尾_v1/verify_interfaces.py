from common_final import *
from reader import Stage5Reader
from generation_reader import GenerationReader
import pyarrow as pa,copy

def main():
 r=Stage5Reader();tests=[]
 def ok(n,v):assert v,n;tests.append({'check':n,'pass':True})
 ok('metadata_all14_COMPLETE_303fields',len(r.catalog['tables'])==14 and all(x['status']=='COMPLETE' for x in r.catalog['tables'].values()) and len(read_json(HERE/'fields_303.json'))==303)
 # One targeted existing cleaned row where legacy8192 was wrong; no source RG or factor math.
 b=r.read_facts('holdings',['parquet_physical_ordinal','value','row_issue_mask'],filters=[('parquet_physical_ordinal','=',1983)],max_rows=1,max_bytes=100000)
 ok('one_real_overlay_row_through_final_router',len(b)==1 and b['value'][0].as_py()==0 and b['row_issue_mask'][0].as_py()&8192==0 and b.schema.metadata[b'quality_route']==r.catalog['tables']['holdings']['quality_version'].encode())
 ok('one_real_Decimal256_preserved',pa.types.is_decimal256(b['value'].type))
 try:r.require_sql_exact('holdings',['value'])
 except TypeError as e:ok('SQL_Decimal256_rejects_DOUBLE', 'DOUBLE' in str(e))
 else:raise AssertionError('SQLprecisionguard failed')
 try:r.require_sql_exact('daily',['ticker'])
 except NotImplementedError:ok('unregistered_new_SQL_view_not_claimed_ready',True)
 else:raise AssertionError('SQLpath claimed')
 try:r.field_contracts('daily',['nonexistent'])
 except ValueError:ok('unknown_sourcefield_rejected',True)
 else:raise AssertionError('unknownfield accepted')
 try:list(r.iter_facts('fundamentals',['date'],as_of='2020-01-01T00:00:00Z',max_total_rows=1,max_total_bytes=10000))
 except RuntimeError:ok('unknown_actual_clock_rejected_without_dataread',True)
 else:raise AssertionError('clock accepted')
 try:GenerationReader(STAGE/'G6_zero_safe_batch1_v1/active_quality_registry.json')
 except (AssertionError,RuntimeError):ok('old_G6_quality_registry_refuses_new_state',True)
 else:raise AssertionError('oldquality silently rebound')
 partial=Stage5Reader();partial.catalog=copy.deepcopy(partial.catalog);partial.catalog['tables']['holdings']['status']='PARTIAL'
 try:list(partial.iter_facts('holdings',['date'],max_total_rows=1,max_total_bytes=10000))
 except RuntimeError:ok('artificial_catalog_incomplete_gate_before_source',True)
 else:raise AssertionError('incomplete accepted')
 try:r.read_for_use('OSAP:2026.10:Price')
 except RuntimeError:ok('unbound_use_guard_fail_closed',True)
 else:raise AssertionError('use purpose open')
 root_receipts=[M/'统一入口1153用途候选中控核查_v1.json',M/'统一入口303字段实际类型中控核查_v1.json']
 for p in root_receipts:assert p.exists()
 atomic_json(HERE/'interface_checks.json',{'status':'PASS_FINAL_ROUTER_BOUNDARIES_PENDING_USE_GUARD','tests':len(tests),'checks':tests,'new_raw_source_RG_reads':0,'actual_cleaned_rows_read':1,'no_repeat_all14_or_303_group_reads':True,'independent_controller_14route_303type_receipts':[binding(p) for p in root_receipts],'factor_math_or_effects':0,'guard_component':'PENDING_B_AND_CONTROLLER'})
 print('PASS',len(tests))
if __name__=='__main__':main()
