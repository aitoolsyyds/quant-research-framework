"""Independent C80 full-wire decoder for A71 shared coordinates."""
from bisect import bisect_right
from collections import Counter
from functools import lru_cache
from hashlib import sha256
import json
import math
import re
import struct

import pyarrow as pa

CODEC='MONTH61_WIRE_DUAL_CARRIER_SORTED_ATOM_V1'
FIELDS=('high','low','close','closeadj','closeunadj','volume')
STATES=('FINITE','SOURCE_NULL','HELD')
NAMES=('source','reason','clock','envelope')
KEY=('period_id','native_security_id','source_id','component_id')
SOURCE_FIELD_ID='42675537fd7e0ea63f8d8c0b2461ddcd058e1ed8048a1abf4913de8afc6854af'
SOURCE_SNAPSHOT_ID='sharadar-full-history-2026-12-01-fixed-snapshot'
SOURCE_RUN_ID='51b73acaa54b6f4ffdc9707938aa0f1fb56b42c8b3a664fe47307fe8526f4b41'

# Explicit roles reconstructed from reviewed public format. Decoder does not import A71.
U=pa.uint32()
I=pa.int32()
L=lambda t:pa.list_(pa.field('element',t))
SCHEMAS={
'coordinates':pa.schema([('namespace',pa.uint8()),('carrier',U),('original',U),('native',pa.int64()),
                         ('date',pa.int32()),('assumed_clock_ns',pa.int64())]),
'atoms':pa.schema([('physical_delta',U),('literal',pa.string())]),
'facts':pa.schema([('native',pa.int64()),('period',U),('source',U),('raw_bits',pa.uint64()),('state',pa.uint8()),
          ('reason',U),('clock',U),('envelope',U),('root',U),('dependency_states',U)]),
'dictionaries':pa.schema([('family',pa.string()),('index',U),('bytes',pa.binary())]),
'paths':pa.schema([('atoms',L(I)),('names',L(I))]),
'derived':pa.schema([('month',U),('leaves',L(I))]),
'graphs':pa.schema([('map',pa.bool_()),('paths',L(U)),('derived',L(U))]),
'states':pa.schema([('labels',L(U)),('lengths',L(U))]),
}


def require(condition,code):
    if not condition:raise ValueError(code)


def wire(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode('utf-8')


def decode_json(buf):
    def collect(pairs):
        d={}
        for k,v in pairs:
            require(k not in d,'JSON_DUPLICATE_FIELD')
            d[k]=v
        return d
    return json.loads(buf,object_pairs_hook=collect)


def at(seq,index):
    require(type(index) is int and 0<=index<len(seq),'DANGLING_REFERENCE')
    return seq[index]


def indices(deltas):
    pos=0
    for i,d in enumerate(deltas):
        require(type(d)is int,'INVALID_DELTA')
        pos+=d
        yield pos


def float_from_u64(v):
    require(type(v)is int and 0<=v<1<<64,'RAW_BITS_RANGE')
    f=struct.unpack('>d',v.to_bytes(8,'big'))[0]
    require(math.isfinite(f),'NONFINITE_RAW_BITS')
    return f


def validate_contract(contract,source_id=SOURCE_FIELD_ID,snapshot=SOURCE_SNAPSHOT_ID):
    require(contract['codec']==CODEC,'UNKNOWN_CODEC_VERSION')
    s=contract['source_snapshot']
    require((s['source_file_id'],s['source_snapshot_id'])==(source_id,snapshot),'SOURCE_FILE_IDENTITY')
    require(contract['original_limit']==s['source_rows'],'SOURCE_LIMIT_IDENTITY')


class Geometry:
    def __init__(self,contract,coord,verify_native=True):
        self.original=tuple(contract['original_prefix'])
        self.end=contract['original_limit']
        require(self.original and self.original[0]==0 and list(self.original)==sorted(set(self.original))
            and self.original[-1]<self.end,'ORIGINAL_ROW_GROUP_AXIS')
        self.ranges={}
        for ns in (1,2):
            ranges=contract['carrier_ranges'][str(ns)]
            expected=0
            for start,width in ranges:
                require(start==expected and width>0,'CARRIER_ROW_GROUP_AXIS')
                expected+=width
            require(ranges,'EMPTY_CARRIER_ROW_GROUP_AXIS')
            self.ranges[ns]=[n for n,width in ranges],expected
        self.lookup={}
        original_ord=set()
        identity_days=set()
        self.count=Counter()
        for ns,c,o,n,d,clock in coord:
            require(ns in self.ranges and type(c)is int and type(o)is int,'CARRIER_OR_ORIGINAL_SCHEMA')
            require(0<=c<self.ranges[ns][1] and 0<=o<self.end,'CARRIER_OR_ORIGINAL_RANGE')
            require((ns,c) not in self.lookup and type(n)is int and n>0 and type(d)is int,'COORDINATE_KEY')
            if verify_native:
                require((n in (641563,641950))==(ns==2) and o not in original_ord and (n,d) not in identity_days,
                        'NATIVE_NAMESPACE_OR_DUPLICATE_PHYSICAL_ROW')
                original_ord.add(o);identity_days.add((n,d))
            require(clock is None or type(clock)is int,'ASSUMED_CLOCK_TYPE')
            self.lookup[ns,c]=o
            self.count[ns]+=1
        self.collision=len({c for ns,c in self.lookup if ns==1}&{c for ns,c in self.lookup if ns==2})

    def locator(self,code):
        carrier_ns,field=divmod(code,6)
        carrier,ns0=divmod(carrier_ns,2)
        ns=ns0+1
        orig=self.lookup.get((ns,carrier))
        require(orig is not None,'UNRESOLVED_COORDINATE')
        cs=self.ranges[ns][0]
        cr=bisect_right(cs,carrier)-1
        rg=bisect_right(self.original,orig)-1
        return f'A61_REAL:P:{ns}:{cr}:{carrier-cs[cr]}:{carrier}:{rg}:{orig-self.original[rg]}:{orig}:{FIELDS[field]}'


class Decoder:
    def __init__(self,tables,geom):
        self.tables=tables
        self.atoms=[]
        prev=None
        literal_last=None
        for delta,lit in tables['atoms']:
            require((delta is None)!=(lit is None),'ATOM_PAYLOAD_UNION')
            if delta is None:
                require(type(lit)is str and not lit.startswith('A61_REAL:P:') and
                    (literal_last is None or lit>literal_last),'LITERAL_AXIS')
                literal_last=lit
            else:
                require(literal_last is None and type(delta)is int and (delta>0 or prev is None),'PHYSICAL_ATOM_ORDER')
                prev=(prev or 0)+delta
                require(0<=prev<1<<32,'PHYSICAL_ATOM_WIDTH')
                lit=geom.locator(prev)
            self.atoms.append(lit)
        self.books={}
        for family,i,body in tables['dictionaries']:
            require(family in (*NAMES,'ref_name','state_label'),'UNKNOWN_DICTIONARY_FAMILY')
            book=self.books.setdefault(family,[])
            require(i==len(book),'DICTIONARY_INDEX_ORDER')
            value=decode_json(body)
            require(wire(value)==body,'DICTIONARY_WIRE_NONCANONICAL')
            if family in NAMES:require(type(value)is dict,'FIELD_GROUP_TYPE')
            else:require(type(value)is str,'REFERENCE_LABEL_TYPE')
            book.append(value)

    @lru_cache(maxsize=384)
    def path(self,i):
        a,n=at(self.tables['paths'],i)
        return [at(self.atoms,x) for x in indices(a)],list(indices(n))

    @lru_cache(maxsize=96)
    def graph(self,index):
        ismap,ps,ds=at(self.tables['graphs'],index)
        require(type(ismap)is bool,'GRAPH_SHAPE')
        tokens=[]
        labels=[]
        for p in ps:
            a,n=self.path(p)
            tokens.extend(a)
            labels.extend(n)
        if ismap:
            keys=[at(self.books.get('ref_name',[]),x) for x in labels]
            require(len(keys)==len(tokens)==len(set(keys)),'NAMED_PATH_KEYS')
            direct=dict(zip(keys,tokens,strict=True))
        else:
            require(not labels,'SEQUENCE_PATH_NAMES')
            direct=tokens
        derives={}
        for ref in ds:
            month,leaves=at(self.tables['derived'],ref)
            name=at(self.atoms,month)
            require(name not in derives and name in tokens,'ORPHAN_OR_REPEAT_MONTH_NODE')
            derives[name]=[at(self.atoms,k) for k in indices(leaves)]
        return direct,derives

    @lru_cache(maxsize=96)
    def dependency_states(self,i):
        labels,lengths=at(self.tables['states'],i)
        require(len(labels)==len(lengths) and sum(lengths)<=2_000_000,'STATE_RUN_SHAPE')
        out=[]
        for l,n in zip(labels,lengths,strict=True):
            require(type(n)is int and n>0,'STATE_RUN_LENGTH')
            out.extend([at(self.books.get('state_label',[]),l)]*n)
        return out

    def rows(self,verify_source=False):
        for native,period,source,bits,state,reason,clock,envelope,root,states in self.tables['facts']:
            out={}
            for family,ref in zip(NAMES,(source,reason,clock,envelope),strict=True):
                d=at(self.books[family],ref)
                require(not out.keys()&d.keys(),'FIELD_GROUP_CONFLICT')
                out.update(d)
            require(not out.keys()&{'native_security_id','security_id','period_id','raw','raw_value','state',
                         'dependency_locators','physical_month_dependencies','dependency_states'},'FACT_FIELD_CONFLICT')
            require(type(native)is int and native>0 and type(period)is int and
                    re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])',str(period)) is not None,'FACT_KEY_DOMAIN')
            tag=at(STATES,state)
            require((bits is not None)==(tag=='FINITE'),'NULL_BITMAP_STATE')
            raw=None if bits is None else float_from_u64(bits)
            direct,derived=self.graph(root)
            out.update(native_security_id=native,security_id=f'SHARADAR:{native}',period_id=str(period),
                raw=raw,raw_value=raw,state=tag,dependency_locators=direct,physical_month_dependencies=derived)
            if states is not None:out['dependency_states']=self.dependency_states(states)
            require(out.get('component_id')=='raw' and out.get('raw_kind')=='float64','FACT_COMPONENT_OR_TYPE')
            if verify_source:
                require(out.get('source_file_id')==SOURCE_FIELD_ID and out.get('source_snapshot_id')==SOURCE_SNAPSHOT_ID,
                        'FACT_SOURCE_FILE_IDENTITY')
                require(out.get('actual_published_at') is None and out.get('actual_available_at') is None,
                        'UNPROVEN_ACTUAL_CLOCK')
            yield out

    def clear(self):
        self.path.cache_clear()
        self.graph.cache_clear()
        self.dependency_states.cache_clear()


def proof(rows,year,stats=None):
    plain=sha256()
    size=0
    seen=set()
    states=Counter()
    for r in rows:
        k=tuple(r[x] for x in KEY)
        require(k[0][:4]==year and k not in seen,'WRONG_YEAR_OR_DUPLICATE_KEY')
        seen.add(k)
        states[r['state']]+=1
        b=wire(r)+b'\n'
        plain.update(b)
        size+=len(b)
        if stats is not None:
            direct=r['dependency_locators']
            ls=list(direct.values()) if type(direct)is dict else direct
            ds=r['physical_month_dependencies']
            stats['ordered_direct_leaf_mentions']+=len(ls)
            stats['repeated_direct_leaf_mentions']+=len(ls)-len(set(ls))
            stats['ordered_derived_leaf_mentions']+=sum(map(len,ds.values()))
            stats['repeated_derived_leaf_mentions']+=sum(len(x)-len(set(x)) for x in ds.values())
            stats['derived_month_roots']+=len(ds)
            stats['full_rows']+=1
            stats['dependency_state_lists_present']+='dependency_states' in r
            if r['state']=='FINITE':
                stats['exact_float64_rows']+=1
                stats['negative_zero_rows']+=struct.pack('>d',r['raw_value']).hex()=='8000000000000000'
            else:stats['raw_null_bitmap_slots']+=1
    return dict(keys=len(seen),states=dict(states),plain_sha256=plain.hexdigest(),key_sha256=sha256(wire(sorted(seen))).hexdigest(),
                uncompressed_bytes=size)
