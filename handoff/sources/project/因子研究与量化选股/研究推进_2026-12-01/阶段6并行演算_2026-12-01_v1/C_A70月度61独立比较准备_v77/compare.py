"""Compare the frozen independent expected rows and canonical producer shards."""
from array import array
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timezone
from fractions import Fraction
from hashlib import sha256
import gzip
from io import BytesIO
import json
import math
from pathlib import Path
import re
import struct

CORE = ('source_version','project_version','parameters','raw_kind','unit_basis','observation_endpoint')
FIELDS = ('high','low','close','closeadj','closeunadj','volume')
MODE = 'legacy-first-strictly-next-XNAS-session-close-v1-assumption'
SCOPE = 'A69_MONTH61_DENSE08_AND_B5_OVERLAY_CALIBRATION_CLOSE_PLUS_ONE_V1'
QUAL = 'MONTH61_FORMAL_CONDITIONAL_NY_QUAL_MODEL_CLOSE_PLUS_ONE_V1_PROPOSAL'
SUFFIX = 'P:namespace:carrier_rg:carrier_offset:carrier_ordinal:orig_rg:orig_offset:orig_ordinal'
RF_NAMES = frozenset({'JKP153:ami_126d','JKP153:prc_highprc_252d','JKP153:rmax1_21d',
                      'JKP153:rmax5_21d','JKP153:rmax5_rvol_21d'})
MONTH = re.compile(r'A61_REAL_STOCKS:SHARADAR:([1-9][0-9]*):([0-9]{4}-[0-9]{2}):closeadj_return')
PUB = re.compile(r'A61_REAL:(FF3|RF):([^:]+):([1-9][0-9]*)')


def wire(value):
    return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def digest(data):
    return sha256(data).hexdigest()


def pairs(entries):
    answer={}
    for key,value in entries:
        if key in answer:
            raise ValueError('DUPLICATE_JSON_PROPERTY:'+key)
        answer[key]=value
    return answer


def read_json(data):
    return json.loads(data,object_pairs_hook=pairs)


def lines(buf, canonical=False, size_cap=8<<20):
    with gzip.GzipFile(fileobj=BytesIO(buf)) as gz:
        while line:=gz.readline(size_cap+1):
            if not line.endswith(b'\n') or len(line)>size_cap:
                raise ValueError('INCOMPLETE_OR_EXCESSIVE_JSONL_RECORD')
            row=read_json(line)
            if canonical and wire(row)+b'\n'!=line:
                raise ValueError('NONCANONICAL_FULL_ROW')
            yield row,line


def clock(text):
    if text is None:return None
    t=datetime.fromisoformat(text)
    if t.utcoffset() is None:
        raise ValueError('TIMEZONE_REQUIRED')
    return t.astimezone(timezone.utc)


def fbits(value):
    if type(value) is not float or not math.isfinite(value):
        raise ValueError('EXACT_FINITE_FLOAT64_REQUIRED')
    return struct.pack('>d',value).hex()


def decode_fraction(value):
    if isinstance(value,str):return Fraction(value)
    if type(value) is not dict or set(value)!={'numerator_hex','denominator_hex'}:
        raise ValueError('EXACT_RATIONAL_WIRE')
    a,b=(value[k] for k in ('numerator_hex','denominator_hex'))
    if not all(type(v)is str and re.fullmatch(r'-?0x[0-9a-f]+',v) for v in (a,b)):
        raise ValueError('EXACT_RATIONAL_HEX_SYNTAX')
    n,d=int(a,16),int(b,16)
    if hex(n)!=a or hex(d)!=b or d<=0 or math.gcd(n,d)!=1:
        raise ValueError('EXACT_RATIONAL_CANONICAL')
    return Fraction(n,d)


def numeric_equal(actual,expected):
    if actual is None or expected is None:return actual is expected
    return (type(actual) is float and type(expected) is float and math.isfinite(actual)
         and math.isfinite(expected) and abs(actual-expected)<=1e-12+1e-10*abs(expected))


def atom_code(namespace,carrier,field):
    if namespace not in (1,2) or type(carrier) is not int or not 0<=carrier<1<<40 or field not in FIELDS:
        raise ValueError('PHYSICAL_ATOM_DOMAIN')
    return (((namespace-1)<<40)+carrier)*8+FIELDS.index(field)


def atom_identity(code):
    if type(code) is not int or code<0:
        raise ValueError('PACKED_ATOM_TYPE')
    q,f=divmod(code,8)
    n,c=divmod(q,1<<40)
    if n not in (0,1) or f>=len(FIELDS):
        raise ValueError('PACKED_ATOM_RANGE')
    return n+1,c,FIELDS[f]


@dataclass(frozen=True)
class Coordinates:
    carrier_rg: int
    carrier_offset: int
    original_rg: int
    original_offset: int
    original_ordinal: int
    native: int
    day: str
    modeled_ready_at: str | None


class Index:
    def __init__(self,locations):
        self.locations=locations
        self.observed={(r.native,r.day) for r in locations.values()}
        if len(self.observed)!=len(locations):raise ValueError('DUPLICATE_NATIVE_DATE_IN_FROZEN_INDEX')

    def atom(self,loc,native,endpoint,score):
        if type(loc) is not str:
            raise ValueError('LOCATOR_STRING_REQUIRED')
        if loc.startswith('A61_REAL:P:'):
            q=loc.split(':')
            if len(q)!=10 or any(re.fullmatch(r'0|[1-9][0-9]*',v) is None for v in q[2:9]):
                raise ValueError('PHYSICAL_LOCATOR_SYNTAX')
            n,cg,cf,co,og,of,oo=map(int,q[2:9])
            record=self.locations.get((n,co))
            if record is None or (cg,cf,og,of,oo,native)!=(record.carrier_rg,record.carrier_offset,
                    record.original_rg,record.original_offset,record.original_ordinal,record.native):
                raise ValueError('PHYSICAL_LOCATOR_FULL_COORDINATE')
            if record.day>endpoint or record.modeled_ready_at is None or clock(record.modeled_ready_at)>score:
                raise ValueError('PHYSICAL_LOCATOR_TIME')
            return atom_code(n,co,q[-1])
        if loc.startswith('A61_REAL:ABSENT:'):
            q=loc.split(':')
            if len(q)!=5 or q[2]!=str(native) or q[-1] not in FIELDS:
                raise ValueError('ABSENT_LOCATOR_SCHEMA')
            d=date.fromisoformat(q[3]).isoformat()
            if d!=q[3] or d>endpoint or (native,d) in self.observed:
                raise ValueError('ABSENT_LOCATOR_OBSERVED_OR_FUTURE')
            return f'ABSENT:{native}:{d}:{q[-1]}'
        if PUB.fullmatch(loc):
            return loc
        raise ValueError('UNKNOWN_DEPENDENCY_LOCATOR')


@dataclass
class Node:
    atoms: array
    literals: tuple

    @classmethod
    def parse(cls,row,index):
        h,atoms,literals=row
        if atoms!=sorted(set(atoms)) or literals!=sorted(set(literals)) or not all(type(x)is str for x in literals):
            raise ValueError('NONCANONICAL_C76_SET')
        places=[]
        for x in atoms:
            n,c,f=atom_identity(x)
            if (n,c) not in index.locations:
                raise ValueError('C76_ATOM_NOT_IN_FROZEN_INDEX')
            places.append(f'Q:{n}:{c}:{f}')
        if digest(wire(sorted(places+literals)))!=h:
            raise ValueError('C76_NODE_DIGEST')
        return h,cls(array('Q',atoms),tuple(literals))

    def leaves(self):
        return set(self.atoms)|set(self.literals)


def node_of(nodes,ref):
    n=nodes[ref['sha256']]
    if ref['count']!=len(n.atoms)+len(n.literals):
        raise ValueError('C76_NODE_COUNT')
    return n.leaves()


def key(row):
    p,n,s,c=(row[f] for f in ('period_id','native_security_id','source_id','component_id'))
    if (type(n)is not int or n<=0 or type(p)is not str or re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])',p) is None
            or row['security_id']!=f'SHARADAR:{n}' or c!='raw' or type(s)is not str):
        raise ValueError('CANDIDATE_KEY_SCHEMA')
    return p,n,s,c


def projections(row,index):
    _,native,_,_=key(row)
    score=clock(row['signal_available_at'])
    endpoint=row['observation_endpoint']
    original=row['dependency_locators']
    direct=list(original.values()) if isinstance(original,dict) else original
    groups=row['physical_month_dependencies']
    if type(direct)is not list or type(groups)is not dict or any(type(x)is not str for x in direct):
        raise ValueError('DEPENDENCY_SCHEMA')
    if not set(groups)<=set(direct):
        raise ValueError('DERIVED_MONTH_WITHOUT_ROOT')
    def resolved(x):
        return index.atom(x,native,endpoint,score)
    roots=set()
    expansion={}
    for loc in direct:
        if loc in groups:
            m=MONTH.fullmatch(loc)
            if m is None or m[1]!=str(native) or m[2]>endpoint[:7] or type(groups[loc])is not list:
                raise ValueError('DERIVED_MONTH_SCOPE')
            roots.add(loc)
            ms=[resolved(x) for x in groups[loc]]
            if any(type(x) is str and not x.startswith('ABSENT:') for x in ms):
                raise ValueError('MONTH_GROUP_CONTAINS_NONPRICE')
            expansion[loc]=set(ms)
        else:
            roots.add(resolved(loc))
    flat=roots-set(expansion)
    for ms in expansion.values():flat.update(ms)
    return roots,expansion,flat


def leaf_comparison(row,expected,index,nodes):
    got,months,flat=projections(row,index)
    root=node_of(nodes,expected['direct_node'])
    want_groups={loc:node_of(nodes,q) for loc,q in expected['month_nodes'].items()}
    want_flat=root-set(want_groups)
    for ls in want_groups.values():want_flat.update(ls)
    return dict(direct_leaf_set=got==root,month_association=months==want_groups,
                complete_physical_and_reference_leaf_set=flat==want_flat), (len(want_flat),len(flat))


def check_expected(e):
    raw=e['raw_value']
    if e['state']=='FINITE':
        if e['raw_kind']!='float64' or fbits(raw)!=e['raw_float64_bits']:
            raise ValueError('C76_FROZEN_RAW_BITS')
        if e['raw_exact'] is not None and fbits(float(decode_fraction(e['raw_exact'])))!=e['raw_float64_bits']:
            raise ValueError('C76_FROZEN_EXACT_WIRE')
    elif e['state'] not in ('SOURCE_NULL','HELD') or raw is not None or e['raw_float64_bits'] is not None:
        raise ValueError('C76_FROZEN_NULL_STATE')


def compare_row(r,e,index,nodes,source,identity):
    if key(r)!=tuple(e['key']):raise ValueError('MISMATCHED_COMPARISON_KEY')
    checks={f:f in r and r[f]==e[f] for f in CORE}
    raw=r['raw_value']
    s=r['state']
    checks['raw_value']=numeric_equal(raw,e['raw_value'])
    checks['state']=s==e['state']
    checks['state_and_scalar_type']=(type(raw)is float and math.isfinite(raw) if s=='FINITE'
          else s in ('SOURCE_NULL','HELD') and raw is None)
    checks['raw_value_alias']='raw' not in r or (type(raw) is type(r['raw']) and
                  (raw is None or fbits(raw)==fbits(r['raw'])))
    signal=clock(r['signal_available_at'])
    at=clock(r['latest_input_available_at'])
    checks['clock']=signal==clock(e['signal_available_at']) and at==clock(e['latest_input_available_at'])
    checks['completion_clock']=clock(r['qualification_model_clock'])==signal==clock(e['qualification_model_at'])
    checks['clock_order']=at is None or at<=signal
    checks['origin_and_unknown_publication']=(r['origin']==r['factor_input_origin']==e['origin']=='REAL'
            and r['assumed_model_id']==MODE and r['qualification_model_id']==QUAL
            and r['scope_profile']==SCOPE and ('score' in r and r['score'] is None)
            and r.get('test_only') is not True
            and all(f in r and r[f] is None for f in ('actual_published_at','actual_available_at'))
            and all(r.get(f) is None for f in ('actual_qualification_published_at','actual_published_available_at',
                                                'actual_historical_publication_at','actual_historical_available_at')))
    checks['source_and_run_identity']=(r['source_file_id']==source['source_file_id']
          and r['source_snapshot_id']==source['source_snapshot_id'] and r['typed_supply_manifest_hash']==identity
          and r['physical_locator_convention']==SUFFIX)
    if r['source_id'] in RF_NAMES:
        checks['reference_roles_and_clock']=(r.get('FF3_is_boolean_only') is True
            and r.get('RF_role')=='JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609'
            and clock(r.get('research_use_not_before'))==clock(e['details']['research_use_not_before']))
        checks['reference_selected_rows']=r.get('selected_rows')==e['details']['selected']
        checks['reference_zero_counts']=r.get('zero_count_by_month')==e['details']['zero_month_counts']
    else:
        checks['input_role_units']=r.get('input_role_units')==e['input_fields']
    leaf,counts=leaf_comparison(r,e,index,nodes)
    checks.update(leaf)
    failed=[f for f,ok in checks.items() if not ok]
    delta=abs(raw-e['raw_value']) if type(raw)is float and type(e['raw_value'])is float else None
    return failed,dict(abs_error=delta,expected_leaf_count=counts[0],actual_leaf_count=counts[1])


def row_fingerprint(r,canonical_line):
    """Independent equality proof for raw payload and ordered dependency wire."""
    return (digest(canonical_line),digest(wire([r['dependency_locators'],r['physical_month_dependencies']])),
            fbits(r['raw_value']) if r['state']=='FINITE' else None)
