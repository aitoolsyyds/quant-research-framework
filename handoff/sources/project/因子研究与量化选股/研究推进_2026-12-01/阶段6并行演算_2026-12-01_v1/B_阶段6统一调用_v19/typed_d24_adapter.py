"""Narrow shared-worker output adapter and API decoder, no source or result reader."""
from declared_numeric import construct_declared,encode_feature,decode_feature,decimal_value,CONTRACT
from frozen_dependencies import get_row_builder

def emit_declared(route,config,security,value,status,reason=(),available=None,component=None,unit='bound component contract',period=None):
 declarations=[c for c in CONTRACT['records']if c['source_id']==route['_sid']and c['route_id']==route['route_id']and c['source_version']==route['_source_version']and c['project_version']==route['project_version']and c['parameters']==route['parameters']and c['input_basis']==route['input_basis']]
 if len(declarations)!=1:raise ValueError('EXACT_DECLARED_ROUTE_INPUT_PROFILE')
 worker=get_row_builder()
 # Existing source math is unchanged. Decimal conversion of a decimal string is exact.
 raw=worker.row(route,config,security,decimal_value(value),status,reason,available,component,unit,period)
 return encode_feature(construct_declared(raw))

def decode_api_record(payload):return decode_feature(payload)
