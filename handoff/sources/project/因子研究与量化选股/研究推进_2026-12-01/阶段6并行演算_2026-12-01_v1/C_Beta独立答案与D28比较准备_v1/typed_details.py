"""Public schema checks for D28 Beta typed/details, no IO or math imports."""
import math

def expected_schema():
 import pyarrow as pa
 return pa.schema([('permaticker',pa.int64()),('raw_value',pa.float64()),('status',pa.string()),('source_id',pa.string()),('definition_version',pa.string()),('month',pa.string()),('decision_at',pa.string()),('latest_required_assumed_at',pa.string()),('actual_available_at',pa.timestamp('ns',tz='UTC')),('actual_published_at',pa.timestamp('ns',tz='UTC'))])
def verify_typed_details(table,details,source_id,version,month,decision):
 if not table.schema.equals(expected_schema(),check_metadata=False):raise ValueError('EXACT_TYPED_SCHEMA_NO_COERCION')
 d={r['permaticker']:r for r in details};rows=table.to_pylist();keys=[r['permaticker']for r in rows]
 if len(d)!=len(details)or len(keys)!=len(set(keys))or set(keys)!=set(d):raise ValueError('TYPED_DETAILS_KEYS_MULTIPLICITY')
 for r in rows:
  ref=d[r['permaticker']]
  for k,v in [('source_id',source_id),('definition_version',version),('month',month),('decision_at',decision)]:
   if r[k]!=v or ref[k]!=v:raise ValueError('SOURCE_VERSION_CLOCK_BINDING:'+k)
  for k in ['status','latest_required_assumed_at','actual_available_at','actual_published_at']:
   if k not in ref or r[k]!=ref[k]:raise ValueError('TYPED_DETAILS_FIELD:'+k)
  if r['actual_available_at']is not None or r['actual_published_at']is not None:raise ValueError('ACTUAL_TIME_MUST_REMAIN_NULL')
  x=r['raw_value'];y=ref['value']
  if x is not None and not math.isfinite(x):raise ValueError('NONFINITE_TYPED_VALUE')
  if x!=y:raise ValueError('TYPED_DETAILS_VALUE')
 return dict(rows=len(rows),finite=sum(r['raw_value']is not None for r in rows),NULL=sum(r['raw_value']is None for r in rows))
