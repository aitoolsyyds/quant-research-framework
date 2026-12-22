from pathlib import Path
import json,copy
import numpy as np
import pyarrow as pa
from input_kernel import derive
from scope_gate import verify_contract,ScopeReject
H=Path(__file__).resolve().parent

def main():
 c=json.loads((H/'contract.json').read_text());calls=[]
 for name,k,v in [('extra_column','source_columns',c['run_scope']['source_columns']+['volume']),('effects','purpose','IC'),('enddate','end','2021-01-01'),('namespace','reference','current2590only'),('unit','price_basis','unadjusted_return'),('RG','row_groups',732)]:
  req=copy.deepcopy(c['run_scope']);req[k]=v
  try:verify_contract(req)
  except ScopeReject as e:calls.append({'case':name,'rejected':True,'error':str(e),'source_body_reads':0})
  else:raise AssertionError(name)
 q=verify_contract(c['run_scope']);assert q['before_source_body']
 dates=np.array(['2020-01-31','2020-02-03','2020-02-04','2020-02-05','2020-02-06'],dtype='datetime64[D]');days=dates.astype(np.int64);closes=(dates.astype('datetime64[ns]').astype(np.int64)+21*3600*10**9);ts=pa.timestamp('ns',tz='UTC')
 def fixture(index,price,flags=None):
  return pa.table({'permaticker':pa.array([1]*len(index),type=pa.int64()),'date':pa.array(dates[index].astype('datetime64[ms]')).cast(pa.date32()),'closeadj':pa.array(price,type=pa.float64()),'closeunadj':pa.array(price,type=pa.float64()),'source_row_id':pa.array(index,type=pa.int64()),'field_issue_mask':pa.array(flags or[0]*len(index),type=pa.uint16()),'available_at':pa.array(closes[np.array(index)+1]).cast(ts),'typed_bucket_physical_ordinal':pa.array(index,type=pa.int64())})
 d,m,qa=derive(fixture([0,1,2],[100.,110.,121.]),days,closes,int(closes[-1]));assert d['return_status'].to_pylist()==[1,0,0];assert abs(d['price_index_return'][1].as_py()-.1)<1e-15;assert m['vendor_observed_month_count'].to_pylist()==[1,2];assert m['monthly_return_status'].to_pylist()==[1,0]
 d,m,qa=derive(fixture([0,2],[100.,121.]),days,closes,int(closes[-1]));assert d['return_status'].to_pylist()==[1,2]and d['price_index_return'].null_count==2
 d,m,qa=derive(fixture([0,1],[100.,110.],[0,32]),days,closes,int(closes[-1]));assert d['return_status'][1].as_py()==3
 (H/'mechanism_tests.json').write_text(json.dumps({'scope_negative_tests':calls,'actual_original_qualification':q,'price_return_fixture_tests':3,'no_unknown_zero_fill':True,'month_rows_not_expanded':True,'source_reads':0},ensure_ascii=False,indent=2)+'\n');print('MECHANISMS_PASS',flush=True)
if __name__=='__main__':main()
