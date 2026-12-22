"""Two exact D24 routes: type from contract, never from current raw value or None."""
from pathlib import Path
from decimal import Decimal,InvalidOperation
from dataclasses import asdict,is_dataclass
import json,re,sys
H=Path(__file__).resolve().parent
from frozen_dependencies import get_api
types=get_api().types
CONTRACT=json.loads((H/'declared_numeric_contracts.json').read_text())
DECIMAL_TEXT=re.compile(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?\Z')

def declaration(row):
 route=row['evidence_ref'].removeprefix('unified:')
 matches=[x for x in CONTRACT['records']if x['source_id']==row['source_id']and x['route_id']==route and x['project_version']==row['project_definition_version']and x['source_version']==row['original_definition_version']and x['parameter_hash']==row['parameter_hash']]
 if len(matches)!=1:raise ValueError('EXACT_SOURCE_ROUTE_PROJECT_PARAMETER_NUMERIC_DECLARATION')
 c=matches[0]
 if row['unit_basis']!=c['unit']:raise ValueError('EXACT_DECLARED_UNIT')
 return c

def decimal_value(value):
 if value is None:return None
 if type(value)is Decimal:
  if not value.is_finite():raise ValueError('NONFINITE_DECIMAL')
  return value
 if type(value)is str and len(value)<=1024 and DECIMAL_TEXT.fullmatch(value):
  try:d=Decimal(value)
  except InvalidOperation:raise ValueError('EXACT_DECIMAL_STRING')
  if d.is_finite():return d
 raise ValueError('DECIMAL_CONTRACT_REJECTS_FLOAT_BOOL_OR_NONFINITE')

def construct_declared(fields):
 """At a new producer boundary, assign kind BEFORE any wire encoding."""
 x=dict(fields);c=declaration(x);x['value_kind']=c['value_kind'];x['raw_value']=decimal_value(x['raw_value']);x['reason_codes']=tuple(x['reason_codes']);return types().FeatureRow(**x)

def decode_feature(payload):
 """Strict API boundary: mismatched kind cannot leak a decimal string as float."""
 x=dict(payload);c=declaration(x)
 if x['value_kind']!=c['value_kind']:raise ValueError('WIRE_KIND_DIFFERS_FROM_DECLARED_SOURCE_KIND')
 if x['raw_value']is not None and type(x['raw_value'])is not str:raise ValueError('DECIMAL_WIRE_REQUIRES_EXACT_STRING_OR_NULL')
 return construct_declared(x)

def encode_feature(row):
 x=asdict(row)if is_dataclass(row)else dict(row);c=declaration(x)
 if x['value_kind']!=c['value_kind']:raise ValueError('ROW_KIND_DIFFERS_FROM_DECLARED_SOURCE_KIND')
 if x['raw_value']is not None and type(x['raw_value'])is not Decimal:raise ValueError('TYPED_DECIMAL_FEATURE_ROW_REQUIRED')
 value=decimal_value(x['raw_value']);x['raw_value']=None if value is None else str(value);return x

def migrate_legacy_payload(payload):
 """Explicit deterministic publication only; no arithmetic and original raw text preserved.
 This is not a permissive decoder. Caller must pin the old frozen artifact/authorization.
 """
 x=dict(payload);c=declaration(x)
 if x['value_kind']not in ['float','decimal']:raise ValueError('UNEXPECTED_LEGACY_KIND')
 if x['raw_value']is not None and type(x['raw_value'])is not str:raise ValueError('LEGACY_EXPECTED_EXACT_DECIMAL_STRING_OR_NULL')
 decimal_value(x['raw_value']);x['value_kind']=c['value_kind'];decode_feature(x);return x
