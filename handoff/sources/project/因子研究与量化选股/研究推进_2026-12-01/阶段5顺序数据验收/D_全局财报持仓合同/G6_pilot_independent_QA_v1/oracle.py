"""Independent QA expectations only. Stdlib, no production converter or data reader."""
import argparse
import hashlib
import json
import re
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import NamedTuple

VERSION = 'independent-value-oracle.1'
CODES = ('VALID','SOURCE_NULL','EMPTY_STRING','NOT_APPLICABLE','INVALID_NUMERIC','NONFINITE',
         'PRECISION_LOSS','INVALID_DATE','INVALID_BOOLEAN','INVALID_NATIVE_ID',
         'UNKNOWN_CODE_PRESERVED','RANGE_OVERFLOW','UNIT_ROLE_UNRESOLVED')
NUM = re.compile(r'^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$')
ISO = re.compile(r'^[0-9]{4}-[0-9]{2}-[0-9]{2}$')
INT64_MAX = 9223372036854775807

class Result(NamedTuple):
    value: object
    parse_code: int
    domain_mask: int
    domain_codes: tuple

def parse(token, field):
    """Return mathematical expected value and parse reason; never round or fill."""
    if field['kind'] not in ('decimal','date','text','bool'):
        raise ValueError('UNSUPPORTED_ORACLE_KIND: ' + str(field['kind']))
    if token is not None and not isinstance(token,str):
        raise TypeError('Source token must be string or None')
    kind = field['kind']
    if kind == 'decimal':
        precision, scale, power = (field.get('decimal_precision',76),field.get('decimal_scale',18),field.get('scale_power10',0))
        if any(type(x) is not int for x in (precision,scale,power)) or not 0 <= scale <= precision <= 76 or precision < 1:
            raise ValueError('Invalid exact Decimal configuration')
        if power and field.get('conversion_confirmed') is not True:
            raise ValueError('UNCONFIRMED_UNIT_TRANSFORM; keep source unit; no expected converted value')
    if token is None: return None,1
    if token == '': return None,2
    if field.get('not_applicable') and token == 'N/A': return None,3
    if kind == 'decimal':
        if token.lower() in ('nan','+nan','-nan','inf','+inf','-inf','infinity','+infinity','-infinity'):
            return None,5
        if not NUM.fullmatch(token): return None,4
        try:
            sign,digits,exp = Decimal(token).as_tuple()
        except InvalidOperation:
            return None,4
        exp += power
        if any(digits) and len(digits)+exp > precision-scale: return None,11
        removed = -exp-scale
        if removed > 0 and any(digits[max(0,len(digits)-removed):]): return None,6
        return Decimal((sign,digits,exp)),0
    if kind == 'date':
        if not ISO.fullmatch(token): return None,7
        try: return date.fromisoformat(token),0
        except ValueError: return None,7
    if kind == 'bool':
        return (token == 'Y',0) if token in ('Y','N') else (None,8)
    return token,10 if field.get('allowed_codes') and token not in field['allowed_codes'] else 0

def count_rules():
    """Accepted count semantics; defaults, not a claim about future A bit layout."""
    return [{'check':'integral'},{'check':'nonnegative'},
            {'check':'range','min':'0','max':str(INT64_MAX)}]

def rules_for(field):
    """Explicit future spec rules win; old64 count intent has a declared QA adapter."""
    if 'domain_checks' in field:
        return field['domain_checks']
    return count_rules() if field.get('semantic_count_int64_target') is True else []

def domain(value, rules):
    """Inspect without changing value. Unsupported or malformed rules fail closed."""
    mask, codes = 0,[]
    for rule in rules:
        kind = rule['check']
        if kind not in ('integral','nonnegative','allowed_codes','range'):
            raise ValueError('UNSUPPORTED_DOMAIN_CHECK: ' + str(kind))
        if kind == 'range' and not any(k in rule for k in ('min','max')):
            raise ValueError('Range requires an explicit boundary')
        if kind == 'allowed_codes' and (not isinstance(rule.get('values'),list) or not rule['values']):
            raise ValueError('allowed_codes requires nonempty values')
        if kind == 'range':
            bounds = {}
            for side in ('min','max'):
                if side in rule:
                    if isinstance(rule[side],float) or isinstance(rule[side],bool):
                        raise ValueError('Range bounds require exact string/int/Decimal')
                    bounds[side] = Decimal(rule[side])
                    if not bounds[side].is_finite(): raise ValueError('Range bound must be finite')
            if 'min' in bounds and 'max' in bounds and bounds['min'] > bounds['max']:
                raise ValueError('Reversed range')
        if value is None: continue
        if kind in ('integral','nonnegative','range') and (not isinstance(value,Decimal) or not value.is_finite()):
            raise TypeError('Numeric domain rules require finite exact Decimal')
        if kind == 'integral':
            _,digits,exp = value.as_tuple()
            bad = exp < 0 and any(digits[max(0,len(digits)+exp):])
            bit,code = 1,1000
        elif kind == 'nonnegative': bad,bit,code = value < 0,2,1001
        elif kind == 'allowed_codes': bad,bit,code = value not in rule['values'],4,1002
        else:
            bad = ('min' in bounds and value < bounds['min']) or ('max' in bounds and value > bounds['max'])
            bit,code = 8,1003
        if bad:
            mask |= bit
            if code not in codes: codes.append(code)
    return mask,tuple(codes)

def evaluate(token, field, *, rules=None):
    value,code = parse(token,field)
    mask,codes = domain(value,rules_for(field) if rules is None else rules)
    return Result(value,code,mask,codes)

def bind_release(root, spec_path, state_path, receipt_paths):
    """Bind ONLY explicitly supplied JSON metadata. No layout guessing/body/hash walk."""
    root = Path(root).resolve(strict=True)
    if not root.is_dir() or not receipt_paths: raise ValueError('Explicit root and receipt metadata required')
    paths = [Path(p).resolve(strict=True) for p in [spec_path,state_path,*receipt_paths]]
    if len(set(paths)) != len(paths): raise ValueError('Distinct metadata paths required')
    bindings = []
    for p in paths:
        if not p.is_relative_to(root) or p.suffix.lower() != '.json':
            raise ValueError('Only explicit JSON metadata inside root may be bound')
        if p.stat().st_size > 16*1024**2: raise ValueError('Metadata file exceeds16MiB; refuse body-like input')
        data = p.read_bytes()
        if not isinstance(json.loads(data),dict): raise ValueError('Metadata must be a JSON object')
        bindings.append({'path':str(p),'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()})
    return {'oracle_version':VERSION,'root':str(root),'spec_path':str(paths[0]),'state_path':str(paths[1]),
            'receipt_paths':[str(p)for p in paths[2:]],'metadata_bindings':bindings,
            'status':'METADATA_BOUND_ONLY_WAIT_FROZEN_PILOT_AND_LAYOUT_ADAPTER',
            'body_reads':0,'production_writes':0,'layout_semantics_validated':False}

if __name__ == '__main__':
    ap = argparse.ArgumentParser(description='Only bind explicit JSON; no actual data QA execution')
    ap.add_argument('--root',required=True)
    ap.add_argument('--spec',required=True)
    ap.add_argument('--state',required=True)
    ap.add_argument('--receipt',action='append',required=True)
    a = ap.parse_args()
    print(json.dumps(bind_release(a.root,a.spec,a.state,a.receipt),ensure_ascii=False,indent=2))
