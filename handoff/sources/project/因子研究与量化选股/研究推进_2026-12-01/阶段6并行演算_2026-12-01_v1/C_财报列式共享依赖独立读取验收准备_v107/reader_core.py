"""Independent wire comparison primitives. Prototype columns are not a D107 schema claim."""
import hashlib
import json
import math
import struct
from collections import defaultdict
from decimal import Decimal
from fractions import Fraction

KEYS=('period_id','security_id','source_id','component_id')

def key(row):
    parts=tuple(row[k] for k in KEYS)
    if any(type(v) is not str or not v for v in parts):
        raise ValueError('INVALID_WIRE_KEY')
    return parts

def check_map(pairs):
    out={}
    for name,value in pairs:
        if name in out:
            raise ValueError('DUPLICATE_DICTIONARY_KEY')
        out[name]=value
    return out

def read_wire(buf):
    def bad_constant(name):
        raise ValueError('NONFINITE_WIRE_CONSTANT:'+name)
    return json.loads(buf,object_pairs_hook=check_map,parse_constant=bad_constant)

def wire(value):
    """Wire equality ignores unordered JSON object insertion order only."""
    return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()

def difference(left,right,path=()):
    """Yield the precise mismatch path without materializing high-fan-out diffs."""
    if type(left) is not type(right):
        yield path,'TYPE'
    elif isinstance(left,dict):
        for name in sorted(left.keys()|right.keys()):
            if name not in left or name not in right:
                yield (*path,name),'MISSING_KEY'
            else:
                yield from difference(left[name],right[name],(*path,name))
    elif isinstance(left,list):
        if len(left)!=len(right):
            yield path,'LENGTH'
        for index,(a,b) in enumerate(zip(left,right)):
            yield from difference(a,b,(*path,index))
    elif isinstance(left,float):
        if not math.isfinite(left) or not math.isfinite(right):
            yield path,'NONFINITE'
        elif struct.pack('>d',left)!=struct.pack('>d',right):
            yield path,'FLOAT_BITS'
    elif left!=right:
        yield path,'VALUE'

def rational_text(text):
    """Recover mathematical exactness without changing the original wire lexeme."""
    if not isinstance(text,str):
        raise ValueError('RATIONAL_TEXT_TYPE')
    value=Fraction(text)
    if str(value)!=text:
        raise ValueError('NONCANONICAL_RATIONAL_TEXT')
    return value

def finite_decimal_fraction(text):
    """Finite decimal string to exact Fraction, including Decimal80 scale."""
    if not isinstance(text,str):
        raise ValueError('DECIMAL_TEXT_TYPE')
    value=Decimal(text)
    if not value.is_finite():
        raise ValueError('NONFINITE_DECIMAL')
    return Fraction(value)

def checked_scalar(row):
    raw=row['raw_exact']
    if row['state']=='FINITE':
        value=rational_text(raw)
        if 'raw_value' in row and row['raw_value']!=raw:
            raise ValueError('RAW_TEXT_MISMATCH')
        if 'raw_numerator' in row and 'raw_denominator' in row:
            if (str(value.numerator),str(value.denominator))!=(row['raw_numerator'],row['raw_denominator']):
                raise ValueError('RATIONAL_INTEGER_PAIR_MISMATCH')
    elif row['state'] in ('SOURCE_NULL','HELD'):
        if raw is not None or row.get('raw_value') is not None:
            raise ValueError('NONFINITE_HAS_VALUE')
    else:
        raise ValueError('UNKNOWN_STATE')

class OrderedGraph:
    """Fixture DAG of object/list/scalar nodes; repeated references stay repeated."""
    def __init__(self,nodes,edges):
        self.nodes={}
        self.edges=defaultdict(list)
        for row in nodes:
            idx=row['id']
            if type(idx) is not int or idx<0 or idx in self.nodes:
                raise ValueError('DUPLICATE_OR_BAD_NODE')
            self.nodes[idx]=(row['kind'],row['atom'])
        for row in edges:
            a,b=row['parent'],row['child']
            if a not in self.nodes or b not in self.nodes:
                raise ValueError('DANGLING_REFERENCE')
            self.edges[a].append((row['position'],row['name'],b))
        for parent,children in self.edges.items():
            children.sort(key=lambda x:x[0])
            if [x[0] for x in children]!=list(range(len(children))):
                raise ValueError('EDGE_POSITION_GAP_OR_DUPLICATE')

    def expand(self,root,max_visits=10_000):
        active=set()
        visited=0
        def walk(i):
            nonlocal visited
            visited+=1
            if visited>max_visits or len(active)>=100:
                raise ValueError('EXPANSION_BUDGET')
            if i in active:
                raise ValueError('DEPENDENCY_CYCLE')
            if i not in self.nodes:
                raise ValueError('DANGLING_ROOT')
            kind,atom=self.nodes[i]
            children=self.edges.get(i,())
            if kind=='atom':
                if children or atom is None:
                    raise ValueError('MALFORMED_ATOM')
                return read_wire(atom)
            if atom is not None:
                raise ValueError('CONTAINER_WITH_SCALAR_PAYLOAD')
            active.add(i)
            try:
                if kind=='list':
                    if any(name is not None for _,name,_ in children):
                        raise ValueError('NAMED_EDGE_IN_LIST')
                    return [walk(child) for _,_,child in children]
                if kind=='dict':
                    if any(type(name) is not str for _,name,_ in children):
                        raise ValueError('MISSING_OBJECT_EDGE_NAME')
                    return check_map((name,walk(child)) for _,name,child in children)
                raise ValueError('UNKNOWN_NODE_KIND')
            finally:
                active.remove(i)
        return walk(root)

def row_from_fixture(fact,graph):
    row=read_wire(fact['head'])
    if not isinstance(row,dict) or 'dependency' in row:
        raise ValueError('MALFORMED_FACT_HEAD')
    if fact['root'] is not None:
        row['dependency']=graph.expand(fact['root'])
    if key(row)!=key(fact) or row['state']!=fact['state']:
        raise ValueError('PROJECTION_IDENTITY_MISMATCH')
    checked_scalar(row)
    return row

def compare_bucket(baseline,candidate):
    """Full-wire keyed compare for one authorized partition. Independent of producer digests."""
    lead={}
    for row in baseline:
        k=key(row)
        if k in lead:
            raise ValueError('DUPLICATE_BASELINE_KEY')
        checked_scalar(row)
        lead[k]=hashlib.sha256(wire(row)).digest()
    seen=set()
    for row in candidate:
        k=key(row)
        if k in seen:
            raise ValueError('DUPLICATE_CANDIDATE_KEY')
        seen.add(k)
        if k not in lead:
            raise ValueError('EXTRA_CANDIDATE_KEY')
        checked_scalar(row)
        if lead.pop(k)!=hashlib.sha256(wire(row)).digest():
            raise ValueError('KEYED_FULL_WIRE_DIFFERENCE:'+repr(k))
    if lead:
        raise ValueError('MISSING_CANDIDATE_KEY')
    return len(seen)
