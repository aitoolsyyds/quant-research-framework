"""Pure compare-only utilities. No paths opened, no calculation kernels imported.
D47 wire decoder follows runner.typed, not a float-only JSON conversion.
Legacy format projection is explicit; unresolved bindings are reported, not guessed.
"""
import gzip
import json
import math
import re
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction

class ComparisonError(ValueError): pass

def canonical(x):
    return json.dumps(x, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)

def decode_wire(x):
    if isinstance(x, list): return [decode_wire(v) for v in x]
    if type(x) is not dict: return x
    if '$d47' not in x: return {k:decode_wire(v) for k,v in x.items()}
    tag=x['$d47']
    fields={'float64_hex':{'$d47','value'}, 'Decimal':{'$d47','value'},
            'Fraction':{'$d47','numerator','denominator'}, 'dict':{'$d47','items'},
            'datetime':{'$d47','value'}, 'date':{'$d47','value'}}
    if tag not in fields or set(x)!=fields[tag]: raise ComparisonError('INVALID_WIRE_TAG_SHAPE')
    if tag=='float64_hex':
        if type(x['value']) is not str: raise ComparisonError('FLOAT_HEX_TEXT_REQUIRED')
        v=float.fromhex(x['value'])
        if not math.isfinite(v): raise ComparisonError('NONFINITE_WIRE_FLOAT')
        return v
    if tag=='Fraction':
        a,b=x['numerator'],x['denominator']
        if type(a)is not int or type(b)is not int or b<=0: raise ComparisonError('INVALID_FRACTION_INTEGERS')
        return Fraction(a,b)
    if tag=='Decimal':
        if type(x['value'])is not str: raise ComparisonError('DECIMAL_TEXT_REQUIRED')
        v=Decimal(x['value'])
        if not v.is_finite():raise ComparisonError('NONFINITE_DECIMAL')
        return v
    if tag in ('date','datetime'):
        return (date if tag=='date' else datetime).fromisoformat(x['value'])
    out={}
    if type(x['items']) is not list:raise ComparisonError('DICT_ITEMS_REQUIRED')
    for item in x['items']:
        if type(item)is not list or len(item)!=2 or type(item[0])is not str or item[0]in out:raise ComparisonError('INVALID_OR_DUPLICATE_DICT_ITEM')
        out[item[0]]=decode_wire(item[1])
    return out

def decode_part(raw, max_uncompressed=32*1024**2):
    """Bounded in-memory gzip JSONL; bytes supplied by a future exact-pin reader."""
    import io
    with gzip.GzipFile(fileobj=io.BytesIO(raw))as f:body=f.read(max_uncompressed+1)
    if len(body)>max_uncompressed:raise ComparisonError('PART_DECOMPRESSED_CAP')
    rows=[decode_wire(json.loads(line))for line in body.splitlines()]
    if len(rows)>256 or any(type(r)is not dict for r in rows):raise ComparisonError('D47_PART_ROW_SHAPE')
    return rows

FINITE={
 'PRICE265':{'FINITE'},'MONTH56':{'FINITE'},'REFERENCE5':{'FINITE','VALID'},
 'DYNAMIC34':{'VALID'},'FISCAL162':{'FINITE'},'HISTORY2':{'FINITE'},
 'AGEFAM2':{'FINITE_VENDOR_OBSERVED_MONTH_COUNT','FINITE_PROJECT_MOMENTUM'},
 'BETA1':{'FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT'}}
NULL={'SOURCE_NULL','NULL','NO_OBSERVED_TARGET_MONTH','NO_OBSERVED_TARGET_HISTORY',
 'NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED','NOT_YOUNGEST_QUINTILE_OR_NO_BIN',
 'LAG_MISSING_FILTERED_OR_UNKNOWN_RETURN','EXCLUDED_AGE_LT12','EXCLUDED_ABS_NOMINAL_LT5',
 'NATIVE_LT72_VALID_PAIRS','LT72_PAIRS','SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED'}

def map_state(family, native, held_states=()):
    if native in FINITE[family]: return 'FINITE'
    if native in NULL:return 'SOURCE_NULL'
    if native in {'HELD','REJECTED'} or native in held_states:return native if native=='REJECTED' else 'HELD'
    raise ComparisonError('UNBOUND_NATIVE_STATE:'+str(native))

def utc(x):
    if x is None:return None
    if isinstance(x, str):x=datetime.fromisoformat(x.replace('Z','+00:00'))
    if not isinstance(x,datetime)or x.tzinfo is None:raise ComparisonError('AWARE_CLOCK_REQUIRED')
    return x.astimezone(timezone.utc).isoformat()

def value(kind, raw):
    if raw is None:return None
    if kind=='integer':
        if type(raw)is not int:raise ComparisonError('INTEGER_TYPE_REQUIRED')
    elif kind=='rational_exact':
        if type(raw)is str:raw=Fraction(raw)
        if type(raw)is not Fraction:raise ComparisonError('EXACT_FRACTION_REQUIRED_NO_FLOAT')
    elif kind=='decimal80_text':
        if type(raw)is str:raw=Decimal(raw)
        if type(raw)is not Decimal or not raw.is_finite():raise ComparisonError('EXACT_DECIMAL_REQUIRED_NO_FLOAT')
    elif kind=='float64':
        if type(raw)is not float or not math.isfinite(raw):raise ComparisonError('BINARY64_REQUIRED')
    else:raise ComparisonError('UNKNOWN_KIND')
    return raw

def first(row, names):
    for k in names:
        if k in row:return row[k]
    raise ComparisonError('MISSING_FIELDS:'+','.join(names))

def normalize_new(row):
    """Validate the standard D46 output after D47 tag decoding."""
    names=('source_id','security_id','component_id','period_id','parameters','source_version','project_version','origin','state','native_state','raw_kind')
    for k in names:
        if k not in row:raise ComparisonError('NEW_MISSING:'+k)
    if row['origin']!='REAL':raise ComparisonError('NEW_ORIGIN_NOT_REAL')
    if not re.fullmatch(r'SHARADAR:[0-9]+',row['security_id']):raise ComparisonError('NATIVE_ID_REQUIRED')
    if row['state']not in ('FINITE','SOURCE_NULL','HELD','REJECTED'):raise ComparisonError('UNKNOWN_UNIFIED_STATE')
    raw=row.get('raw_value')
    # D46 exact values can also be emitted in raw_exact sidecar. Require agreement.
    if row['raw_kind']in ('rational_exact','decimal80_text'):
        if raw is None and row.get('raw_exact')is not None:raw=row['raw_exact']
        if raw is not None and row.get('raw_exact')is not None and value(row['raw_kind'],raw)!=value(row['raw_kind'],row['raw_exact']):raise ComparisonError('EXACT_SIDECAR_CONFLICT')
    raw=value(row['raw_kind'],raw)
    if (row['state']=='FINITE')!=(raw is not None):raise ComparisonError('STATE_VALUE_CONTRADICTION')
    r={k:row[k]for k in names};r['raw']=raw
    r['latest_input_available_at']=utc(row.get('latest_input_available_at'))
    r['signal_available_at']=utc(row.get('signal_available_at'))
    r['reason']=row.get('reason_codes',row.get('reason',[]))
    r['unit_basis']=row.get('unit_basis')
    return r

def project_old(row, family, binding):
    """Explicit legacy-to-standard projection; binding is per exact source/file.
    Caller must validate pin before supplying bytes. No arbitrary fallback or source math.
    Missing legacy metadata requires a named binding and is audited in bound_fields.
    """
    sid=row.get('source_id')
    if sid!=binding['source_id']:raise ComparisonError('OLD_SOURCE_IDENTITY')
    aliases={'raw_value':('raw_exact','raw_decimal80_text','raw_value','raw','value'),
      'raw_kind':('scalar_kind','raw_kind'),'native_state':('original_component_status','value_status','state','status'),
      'latest_input_available_at':('latest_input_available_at','latest_required_assumed_or_modeled_at','latest_dependency_available_at','latest_required_assumed_at','assumed_available_at'),
      'signal_available_at':('signal_available_at','decision_at')}
    out={'source_id':sid};bound=[]
    for key in ('source_version','project_version','parameters','component_id','raw_kind'):
        keys=aliases.get(key,(key,))
        # AGE/FAM's `version` is the frozen mathematical project version.
        if key=='project_version'and family=='AGEFAM2':keys=('project_version','version')
        # FISCAL legacy parameters are selected-data provenance, not request parameters.
        if key=='parameters'and family=='FISCAL162':keys=()
        present=next((k for k in keys if k in row),None)
        if present is not None:v=row[present]
        else:
            if key not in binding.get('metadata_bound_fields',[]):raise ComparisonError('UNBOUND_OLD_METADATA:'+key)
            v=binding[key];bound.append(key)
        if key=='raw_kind':v={'float':'float64','decimal':'decimal80_text'}.get(v,v)
        if v!=binding[key]:raise ComparisonError('OLD_BINDING_MISMATCH:'+key)
        out[key]=v
    out['security_id']=row.get('security_id')
    if out['security_id']is None and family in ('AGEFAM2','BETA1'):
        native=row.get('permaticker')
        if type(native)is int and native>=0:out['security_id']='SHARADAR:'+str(native)
        elif type(native)is str and re.fullmatch('[0-9]+',native):out['security_id']='SHARADAR:'+native
        else:raise ComparisonError('NATIVE_PERMATICKER_TYPE')
    if not re.fullmatch(r'SHARADAR:[0-9]+',str(out['security_id'])):raise ComparisonError('OLD_NATIVE_ID_REQUIRED')
    if row.get('origin','REAL')!='REAL':raise ComparisonError('OLD_NOT_REAL')
    if 'origin'not in row:
        if not binding.get('origin_bound_by_pin'):raise ComparisonError('OLD_ORIGIN_UNBOUND')
        bound.append('origin')
    out['origin']='REAL'
    period=row.get('research_score_period',row.get('period_id',row.get('period',row.get('month'))))
    if period in ('2020-12','2020-12-31')and binding['period_id']=='202012':period='202012'
    if period!=binding['period_id']:raise ComparisonError('OLD_PERIOD_MISMATCH')
    out['period_id']=period
    native=first(row,aliases['native_state']);out['native_state']=native
    out['state']=map_state(family,native,binding.get('held_states',()))
    out['raw_value']=first(row,aliases['raw_value'])
    # A JSON float-kind raw may be an integer literal; conversion is explicit by declared kind.
    if out['raw_kind']=='float64'and type(out['raw_value'])is int:out['raw_value']=float(out['raw_value'])
    out['latest_input_available_at']=first(row,aliases['latest_input_available_at'])
    out['signal_available_at']=first(row,aliases['signal_available_at'])
    out['unit_basis']=row.get('unit_basis',row.get('output_unit',row.get('unit','BOUND_SOURCE_COMPONENT_UNITS')))
    out['reason']=row.get('reason',row.get('reason_codes',row.get('reasons',native)))
    if type(out['reason'])is str:out['reason']=[out['reason']]
    normalized=normalize_new(out);normalized['bound_fields']=bound
    return normalized

def key(row):return tuple(row[k]for k in ('source_id','security_id','component_id','period_id'))+(canonical(row['parameters']),row['raw_kind'])

def compare_rows(expected, actual, tolerances=None):
    """Already normalized rows. Float tolerances have explicit version/evidence bindings.
    Exact float equality needs no approximate tolerance; unequal floats without evidence
    remain TOLERANCE_UNBOUND, never get a guessed epsilon.
    """
    tolerances=tolerances or {};diff=[]
    def index(rows, side):
        out={}
        for r in rows:
            k=key(r)
            if k in out:diff.append({'kind':'DUPLICATE_KEY','side':side,'key':k})
            else:out[k]=r
        return out
    e,a=index(expected,'old'),index(actual,'new')
    for k in sorted(e.keys()-a.keys()):diff.append({'kind':'MISSING_KEY','key':k})
    for k in sorted(a.keys()-e.keys()):diff.append({'kind':'EXTRA_KEY','key':k})
    for k in e.keys()&a.keys():
        x,y=e[k],a[k]
        for f in ('source_version','project_version','origin','state','native_state','latest_input_available_at','signal_available_at','reason','unit_basis'):
            if x.get(f)!=y.get(f):diff.append({'kind':'METADATA','key':k,'field':f,'old':x.get(f),'new':y.get(f)})
        u,v=x['raw'],y['raw']
        if u is None or v is None:
            if u is not v:diff.append({'kind':'ZERO_NULL_OR_STATE','key':k})
        elif x['raw_kind']!='float64':
            if type(u)is not type(v)or u!=v:diff.append({'kind':'EXACT_VALUE_OR_TYPE','key':k})
        elif type(u)is not float or type(v)is not float:diff.append({'kind':'FLOAT_TYPE','key':k})
        elif u.hex()!=v.hex():
            t=tolerances.get(x['source_id'])
            if not t:diff.append({'kind':'TOLERANCE_UNBOUND','key':k,'old_hex':u.hex(),'new_hex':v.hex(),'absolute_error':abs(v-u),'relative_error':abs(v-u)/abs(u) if u else None})
            else:
                if set(t)!={'atol','rtol','evidence','version'}or not t['evidence']or not t['version']:raise ComparisonError('TOLERANCE_EVIDENCE_REQUIRED')
                at,rt=t['atol'],t['rtol']
                if type(at)not in (int,float)or type(rt)not in (int,float)or not math.isfinite(at)or not math.isfinite(rt)or min(at,rt)<0:raise ComparisonError('INVALID_TOLERANCE')
                if abs(v-u)>at+rt*abs(u):diff.append({'kind':'FLOAT_VALUE','key':k})
    return {'status':'MATCH'if not diff else 'DIFFERENCES','old_rows':len(e),'new_rows':len(a),'differences':diff,'counts':dict(Counter(d['kind']for d in diff))}
