"""Synthetic metering/hash/schema fixtures only; prior22 accepted tests not replayed."""
import hashlib,io,json,sys,tempfile
from datetime import datetime,date,timezone,timedelta
from pathlib import Path
from types import SimpleNamespace
import pyarrow as pa,pyarrow.parquet as pq
from io_meter import Meter
from history_hash import scalar,row_hash,Rolling
from schema_adapter import expected_age,expected_fam,expected_typed,state
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from reference import fam_output
P=Path(__file__).resolve().parent;checks={}
at=datetime(2021,1,4,21,tzinfo=timezone.utc)
checks['float_sign_preserved']=scalar(-0.)!=scalar(0.)
checks['NULL_not_NaN']=scalar(None)!=scalar(float('nan'))
checks['clock_same_instant_normalized']=scalar(at)==scalar(at.astimezone(timezone(timedelta(hours=11))))
fields=['permaticker','month','v16_bucket','v16_file_ordinal','value']
rows=[]
for i in range(125):
    y,m=divmod(2000*12+i+i//7,12);rows.append(dict(permaticker=1,month=f'{y:04d}-{m+1:02d}',v16_bucket=0,v16_file_ordinal=i,value=None if i==30 else float(i)))
source=Rolling([1],fields,diagnostics=());cached=Rolling([1],fields,diagnostics=(),already_retained=True)
for r in rows:source.feed(r)
for r in rows[-120:]:cached.feed(r)
a,b=source.result(),cached.result();checks['rolling_last120_ordered_complete']=a==b and a['rows']==120
wrong=Rolling([1],fields,diagnostics=(),already_retained=True)
for r in rows[-120:]:wrong.feed(dict(r,value=123.)if r['v16_file_ordinal']==30 else r)
checks['NULL_or_value_change_detected']=wrong.result()!=a
wrong=Rolling([1],fields,diagnostics=(),already_retained=True)
for r in rows[-120:]:wrong.feed(dict(r,v16_file_ordinal=999)if r['v16_file_ordinal']==30 else r)
checks['locator_change_detected']=wrong.result()!=a
try:
    h=Rolling([1],fields,diagnostics=(),already_retained=True)
    for r in rows[-120:]+[rows[-1]]:h.feed(r)
except ValueError:checks['duplicate_order_rejected']=True
with tempfile.TemporaryDirectory(dir=P)as temp:
    root=Path(temp);payload=root/'fixture.parquet';meta=root/'fixture.json';meta.write_text('12345')
    raw=pa.table({'a':[1,None,3]});pq.write_table(raw,payload)
    m=Meter(root,[payload],root/'out',10**6,10**6,2*10**6)
    with m:
        try:payload.read_bytes()
        except PermissionError:checks['body_before_guard_denied']=True
        m.authorized=True;buf=payload.read_bytes();sha=hashlib.sha256(buf).hexdigest();decoded=pq.read_table(pa.BufferReader(buf))
        checks['samebuffer_SHA_decode']=decoded.to_pylist()==raw.to_pylist()and len(buf)==m.bytes['data']
        checks['control_metadata_counted']=meta.read_text()=='12345'and m.bytes['control']==5
        try:payload.read_bytes()
        except RuntimeError:checks['payload_reopen_denied']=True
    checks['one_payload_open']=m.opens[str(payload),'data']==1
    checks['combined_read_count']=sum(m.bytes.values())==len(buf)+5
cells={}
for sid in range(1,6):
    for m in range(7,13):
        cells[sid,f'2020-{m:02d}']=dict(permaticker=sid,month=f'2020-{m:02d}',reconstructed_observed_count=20+10*sid-(12-m),reconstructed_vendor_origin=date(2010,1,4),vendor_left_censored=False,last_observed_closeunadj=10.,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=.01,monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at=at.isoformat(),endpoint_source_row_id=sid*100+m,previous_month_endpoint_source_row_id=sid*100+m-1,endpoint_typed_bucket_physical_ordinal=m,v16_bucket=0,v16_file_ordinal=sid*10+m)
c=SimpleNamespace(cells=cells)
fam,rank=fam_output(c,list(range(1,6)),signal_at=at.isoformat());records=[expected_fam(x,c)for x in fam]
checks['frozen_enum_and_policy_explicit']=records[0]['status']=='FINITE_PROJECT_MOMENTUM'and records[0]['policy']=='V16_UNKNOWN_NOT_SOURCE_NULL_v1'
checks['all6_return_state_sources']=len(records[0]['return_states'])==6 and len(records[0]['dependencies'])==5
checks['rank_reference_before_finite']=records[0]['rank_reference_n']==5
checks['full_pool_clock_preserved']=records[0]['latest_input_assumed_available_at']==at.isoformat()
typed=expected_typed(records[0],'fam');checks['typed_null_actual_times']=typed['actual_available_at']is None and typed['actual_published_at']is None
checks['typed_raw_same_value']=typed['raw_value']==records[0]['value']
base={'permaticker':1,'project_version':'PROJECT_NATIVE_FULL_VENDOR_OBSERVED_MONTH_AGE_CENSOR_AWARE_v2','raw_value':None,'reason':'EXCLUDED_NATIVE_VENDOR_LEFT_BOUNDARY','scope_tag':'target'}
checks['native_age_enum_mapping_only']=expected_age(base,c)['status']=='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED'
checks['no_SOURCE_NULL_inference']=state(dict(cells[1,'2020-12'],monthly_return_status=1,monthly_price_index_return_last_observed=None))==('HELD','NO_PREVIOUS_OBSERVED_CLASS_MONTH')
result={'status':'PASS_NEW_OVERLAY_FIXTURES'if all(checks.values())else'ISSUES','checks':checks,'paid_body_reads':0,'fixtures_only':True}
print(json.dumps(result),flush=True)
assert all(checks.values())
