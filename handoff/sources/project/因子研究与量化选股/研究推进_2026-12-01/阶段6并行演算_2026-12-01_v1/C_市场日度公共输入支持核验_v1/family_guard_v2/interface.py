"""Effective public QA interface v2. Reuses immutable v1 parser; exact family guard."""
from pathlib import Path
import hashlib
import importlib.util
BASE=Path(__file__).resolve().parents[1]/'public_support.py'
# Frozen base pin is filled at delivery generation and checked before import.
BASE_SHA='00d8ea03b0a6be3fd4af19df9cf0feb282b2b326064d0302167171c2d0988d88'
if hashlib.sha256(BASE.read_bytes()).hexdigest()!=BASE_SHA:
    raise ValueError('Frozen v1 parser binding drift')
spec=importlib.util.spec_from_file_location('c_public_support_frozen_v1',BASE)
base=importlib.util.module_from_spec(spec);spec.loader.exec_module(base)
SCHEMAS={('Mkt-RF','SMB','HML','RF'):'FF3',
         ('Mkt-RF','SMB','HML','RMW','CMA','RF'):'FF5'}

def family_of(parsed):
    family=SCHEMAS.get(tuple(parsed['columns']))
    if family is None:
        raise ValueError('Unknown public factor family schema')
    if parsed.get('source_family',family)!=family:
        raise ValueError('Declared family conflicts with actual columns')
    return family

def read_public_archive(path,frequency):
    parsed=base.read_public_archive(path,frequency)
    parsed['source_family']=family_of(parsed)
    return parsed

def role_lookup(parsed,day,role,*,purpose,use):
    family=family_of(parsed)
    required={'FRENCH_FF3':'FF3','FRENCH_FF5':'FF5'}.get(role)
    if required is not None and family!=required:
        raise ValueError('Role/family mismatch: '+role+' cannot consume '+family)
    result=base.role_lookup(parsed,day,role,purpose=purpose,use=use)
    result['source_family']=family
    result['source_columns']=list(parsed['columns'])
    result['role']=role
    # Shared market/RF roles retain source-family identity; no cross-family fallback.
    return result
