"""Typed deserialization API for the two declared D24 routes, no calculation or reader."""
import json
from declared_numeric import decode_feature

def deserialize_features(text):
 if type(text)is not str or len(text.encode())>16777216:raise ValueError('BOUNDED_JSON_FEATURE_PAYLOAD')
 payload=json.loads(text)
 if type(payload)is not list or len(payload)>5180:raise ValueError('BOUNDED_FEATURE_ROW_LIST')
 rows=[];keys=set()
 for record in payload:
  row=decode_feature(record);key=(row.source_id,row.security_id,row.period_id,row.component_id,row.evidence_ref)
  if key in keys:raise ValueError('DUPLICATE_TYPED_FEATURE_KEY')
  keys.add(key);rows.append(row)
 return rows
