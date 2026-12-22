"""A66 sorted physical atom and dependency graph, adapted to the full A70 wire."""
from bisect import bisect_right
from collections import Counter
from functools import lru_cache
from itertools import accumulate, groupby
import json
import math
import os
from hashlib import sha256
from struct import pack, unpack

import pyarrow as pa
import pyarrow.parquet as pq

VERSION='MONTH61_WIRE_DUAL_CARRIER_SORTED_ATOM_V1'
FIELDS=('high','low','close','closeadj','closeunadj','volume')
STATES=('FINITE','SOURCE_NULL','HELD')
STATE_ID={s:i for i,s in enumerate(STATES)}
SOURCE_FIELDS=('source_id','source_version','project_version','registration_scope_project_version',
               'parameters','component_id','raw_kind','scalar_kind','unit_basis','unit','input_role_units',
               'input_basis','reference_vintage','FF3_is_boolean_only','RF_role','source_contract_hash',
               'execution_version','execution_scope_version','scope_profile')
CLOCK_FIELDS=('signal_available_at','qualification_model_clock','latest_input_available_at',
              'latest_dependency_available_at','actual_published_at','actual_available_at',
              'actual_published_available_at','rejected_future_dependency_clock',
              'economic_dependency_end','research_use_not_before','observation_endpoint')
REASON_FIELDS=('reason','status','held_reasons','known_null_reason')
EXACT_KEY=('period_id','native_security_id','source_id','component_id')
POINTER_SIZE=128
U=pa.uint32()
I=pa.int32()
L=lambda t:pa.list_(pa.field('element',t))
B=pa.binary()
SCHEMAS={
    'facts':pa.schema([('native',pa.int64()),('period',U),('source',U),('raw_bits',pa.uint64()),
        ('state',pa.uint8()),('reason',U),('clock',U),('envelope',U),('root',U),('dependency_states',U)]),
    'dictionaries':pa.schema([('family',pa.string()),('index',U),('bytes',B)]),
    'coordinates':pa.schema([('namespace',pa.uint8()),('carrier',U),('original',U),
        ('native',pa.int64()),('date',pa.int32()),('assumed_clock_ns',pa.int64())]),
    'atoms':pa.schema([('physical_delta',U),('literal',pa.string())]),
    'paths':pa.schema([('atoms',L(I)),('names',L(I))]),
    'derived':pa.schema([('month',U),('leaves',L(I))]),
    'graphs':pa.schema([('map',pa.bool_()),('paths',L(U)),('derived',L(U))]),
    'states':pa.schema([('labels',L(U)),('lengths',L(U))]),
}
CARRIER_NAMES=('namespace','carrier','original','native','date','assumed_clock_ns')
ORIG='A61_REAL:P:'
COORDINATE_WIRE='namespace, carrier ordinal, original ordinal, native, date days since 1970, assumed UTC nanoseconds'


def need(cond,reason):
    if not cond:
        raise ValueError(reason)


def fbits(x):
    if x is None:
        return None
    need(type(x) is float and math.isfinite(x),'EXPECTED_FINITE_FLOAT64_OR_NULL')
    return unpack('>Q',pack('>d',x))[0]


def fvalue(x):
    return None if x is None else unpack('>d',pack('>Q',x))[0]


def row_key(r):
    return tuple(r[n] for n in EXACT_KEY)


def extract(row,names):
    return {k:row.pop(k) for k in names if k in row}


class Geometry:
    """A group start and observed coordinate, each in its own source namespace."""
    def __init__(self,contract,coordinates):
        self.contract=contract
        self.original=contract['original_prefix']
        self.limit=contract['original_limit']
        self.ranges={int(ns):ranges for ns,ranges in contract['carrier_ranges'].items()}
        self.starts={ns:[r[0] for r in ranges] for ns,ranges in self.ranges.items()}
        self.coordinates=coordinates
        need(set(self.ranges)=={1,2} and self.original[0]==0 and
             self.original==sorted(set(self.original)) and self.original[-1]<self.limit,'COORDINATE_SOURCE_AXES')
        for ranges in self.ranges.values():
            need(ranges and ranges[0][0]==0 and all(start>=0 and count>0 for start,count in ranges)
                 and all(a+count==b for (a,count),(b,_) in zip(ranges,ranges[1:])), 'CONTIGUOUS_SOURCE_ROW_GROUPS')

    @staticmethod
    def pack(ns,carrier,f):
        code=(carrier*2+ns-1)*len(FIELDS)+f
        need(0<=code<2**32,'PACKED_PHYSICAL_AXIS_OVERFLOW')
        return code

    def tuple_for(self,code):
        co_ns,f=divmod(code,len(FIELDS))
        carrier,ns=divmod(co_ns,2)
        ns+=1
        oid,native,d,at=self.coordinates[ns,carrier]
        gr=bisect_right(self.original,oid)-1
        cgr=bisect_right(self.starts[ns],carrier)-1
        start,width=self.ranges[ns][cgr]
        need(0<=oid<self.limit and 0<=carrier-start<width,'PHYSICAL_COORDINATE_BOUNDS')
        return (ns,cgr,carrier-start,carrier,gr,oid-self.original[gr],oid,FIELDS[f])

    def parse(self,locator):
        s=locator.split(':')
        need(len(s)==10 and s[:2]==['A61_REAL','P'] and s[2] in ('1','2') and s[-1] in FIELDS,
             'EXACT_DUAL_CARRIER_LOCATOR')
        nums=tuple(map(int,s[2:9]))
        need([str(v) for v in nums]==s[2:9], 'CANONICAL_PHYSICAL_COORDINATE')
        code=self.pack(nums[0],nums[3],FIELDS.index(s[-1]))
        need(self.tuple_for(code)==(*nums,s[-1]),'PHYSICAL_SOURCE_COORDINATE_MISMATCH')
        return code

    def locator(self,code):
        return ORIG+':'.join(map(str,self.tuple_for(code)))


class Encoder:
    def __init__(self,reuse,geometry):
        self.canonical,self.delta,self.intern=reuse
        self.geometry=geometry
        self.raw_rows=[]
        self.atoms=self.intern()
        self.names=self.intern()
        self.paths=self.intern()
        self.derived=self.intern()
        self.graphs=self.intern()
        self.state_labels=self.intern()
        self.state_runs=self.intern()
        self.fieldbooks={k:self.intern() for k in ('source','reason','clock','envelope')}
        self.physical={}
        self.paths_used=Counter()
        self.rows_by_source=Counter()

    def atom(self,leaf):
        need(type(leaf) is str and leaf,'DEPENDENCY_LEAF_MUST_BE_TEXT')
        if leaf in self.atoms.lookup:
            return self.atoms.lookup[leaf]
        idx=self.atoms.add(leaf)
        if leaf.startswith(ORIG):
            self.physical[idx]=self.geometry.parse(leaf)
        return idx

    def graph(self,dependencies,derived):
        need(type(dependencies) in (list,dict) and type(derived) is dict,'EXACT_GRAPH_KIND')
        mapped=type(dependencies) is dict
        names=tuple(self.names.add(v) for v in dependencies) if mapped else ()
        leaves=dependencies.values() if mapped else dependencies
        paths=tuple(self.atom(leaf) for leaf in leaves)
        chunks=tuple(self.paths.add((paths[i:i+POINTER_SIZE],names[i:i+POINTER_SIZE]))
                     for i in range(0,len(paths),POINTER_SIZE))
        if derived:
            need(set(derived)<=set(leaves),'MONTH_NODE_NOT_REFERENCED')
        children=[]
        for month,items in sorted(derived.items()):
            need(type(items)is list,'MONTH_LEAF_LIST')
            children.append(self.derived.add((self.atom(month),tuple(self.atom(x) for x in items))))
            self.paths_used['derived_leaf_references']+=len(items)
        self.paths_used['direct_leaf_references']+=len(paths)
        return self.graphs.add((mapped,chunks,tuple(children)))

    def depstates(self,seq):
        need(type(seq)is list and all(type(x)is str for x in seq),'EXACT_ORDERED_STATES')
        rle=tuple((self.state_labels.add(label),sum(1 for _ in run)) for label,run in groupby(seq))
        return self.state_runs.add(rle)

    def add(self,row):
        r=dict(row)
        native=r.pop('native_security_id')
        security=r.pop('security_id')
        period=r.pop('period_id')
        need(type(native)is int and native>0 and security==f'SHARADAR:{native}' and
             type(period)is str and len(period)==6 and period==str(int(period)),'EXACT_AXIS')
        raw=fbits(r.pop('raw_value'))
        legacy=fbits(r.pop('raw'))
        state=STATE_ID[r.pop('state')]
        need(raw==legacy and (raw is not None)==(state==STATE_ID['FINITE']),'TYPED_RAW_AND_STATE')
        direct,derived=r.pop('dependency_locators'),r.pop('physical_month_dependencies')
        graph=self.graph(direct,derived)
        states=self.depstates(r.pop('dependency_states')) if 'dependency_states' in r else None
        shared={}
        for bucket,cols in [('source',SOURCE_FIELDS),('reason',REASON_FIELDS),('clock',CLOCK_FIELDS)]:
            shared[bucket]=self.fieldbooks[bucket].add(self.canonical(extract(r,cols)))
        shared['envelope']=self.fieldbooks['envelope'].add(self.canonical(r))
        need(row['component_id']=='raw' and row['raw_kind']=='float64','SCOPE_COMPONENT_KIND')
        self.rows_by_source[row['source_id']]+=1
        self.raw_rows.append(dict(native=native,period=int(period),raw_bits=raw,state=state,
                               root=graph,dependency_states=states,**shared))

    def tables(self):
        # Sort typed codes first, as in A66 V4. Delta coding does not reorder a dependency list.
        order=sorted(range(len(self.atoms.rows)),key=lambda i:(0,self.physical[i]) if i in self.physical
                     else (1,self.atoms.rows[i]))
        inverse=[0]*len(order)
        coords=set()
        values=[]
        previous=0
        for target,old in enumerate(order):
            inverse[old]=target
            if old in self.physical:
                code=self.physical[old]
                need(code>=previous,'SORTED_PACKED_ATOM_AXIS')
                co_ns = code//len(FIELDS)
                carrier,ns=divmod(co_ns,2)
                coords.add((ns+1,carrier))
                values.append(dict(physical_delta=code-previous,literal=None))
                previous=code
            else:
                values.append(dict(physical_delta=None,literal=self.atoms.rows[old]))
        yield 'atoms',values
        yield 'coordinates',[dict(zip(CARRIER_NAMES,(ns,co,*self.geometry.coordinates[ns,co]),strict=True))
                             for ns,co in sorted(coords)]
        yield 'facts',self.raw_rows
        books=dict(self.fieldbooks,ref_name=self.names,state_label=self.state_labels)
        yield 'dictionaries',[dict(family=k,index=i,bytes=self.canonical(v) if type(v)is str else v)
                              for k,book in books.items() for i,v in enumerate(book.rows)]
        yield 'paths',[dict(atoms=self.delta([inverse[x] for x in atoms]),names=self.delta(list(names)))
                       for atoms,names in self.paths.rows]
        yield 'derived',[dict(month=inverse[month],leaves=self.delta([inverse[x] for x in paths]))
                         for month,paths in self.derived.rows]
        yield 'graphs',[dict(map=m,paths=p,derived=d) for m,p,d in self.graphs.rows]
        yield 'states',[dict(labels=[x for x,n in v],lengths=[n for x,n in v]) for v in self.state_runs.rows]


def parquet_table(path,name,rows,remaining):
    t=pa.Table.from_pylist(rows,schema=SCHEMAS[name])
    sink=pa.BufferOutputStream()
    pq.write_table(t,sink,compression='zstd',compression_level=6,
                   use_dictionary=name in ('facts','dictionaries'),row_group_size=32768,
                   write_statistics=name in ('facts','coordinates'))
    body=sink.getvalue()
    need(len(body)<=remaining,'CODEC_OUTPUT_BUDGET')
    with path.open('xb') as f:
        f.write(body)
        f.flush()
        os.fsync(f.fileno())
    return dict(rows=len(t),arrow_bytes=t.nbytes,bytes=len(body),sha256=sha256(body).hexdigest())


def restore_table(path,name,body):
    t=pq.ParquetFile(pa.BufferReader(body)).read(use_threads=False)
    need(t.schema.equals(SCHEMAS[name],check_metadata=True),'COMPRESSED_SCHEMA_DRIFT:'+name)
    return t


def at(items,i):
    need(type(i)is int and 0<=i<len(items),'DEPENDENCY_REFERENCE_OUTSIDE_INDEX')
    return items[i]


class Decoder:
    def __init__(self,tables,contract):
        self.tables=tables
        positions={}
        for r in tables['coordinates']:
            k=r['namespace'],r['carrier']
            need(k not in positions,'COORDINATE_DICTIONARY_REPEAT')
            positions[k]=tuple(r[x] for x in CARRIER_NAMES[2:])
        geom=Geometry(contract,positions)
        self.atoms=[]
        previous=0
        in_literal=False
        for r in tables['atoms']:
            delta,literal=r['physical_delta'],r['literal']
            need((delta is None)!=(literal is None),'INVALID_TAGGED_ATOM')
            if delta is not None:
                need(not in_literal and (not self.atoms or delta>0),'INVALID_SORTED_ATOM_AXIS')
                previous+=delta
                literal=geom.locator(previous)
            else:
                need(not literal.startswith(ORIG),'PHYSICAL_LEAF_IN_LITERAL_AXIS')
                in_literal=True
            self.atoms.append(literal)
        self.books={}
        for r in tables['dictionaries']:
            book=self.books.setdefault(r['family'],[])
            need(r['index']==len(book),'INVALID_DICTIONARY_INDEX')
            book.append(json.loads(r['bytes']))

    @lru_cache(maxsize=1024)
    def path(self,i):
        token=at(self.tables['paths'],i)
        return ([at(self.atoms,j) for j in accumulate(token['atoms'])],list(accumulate(token['names'])))

    @lru_cache(maxsize=128)
    def graph(self,i):
        root=at(self.tables['graphs'],i)
        atoms,names=[],[]
        for p in root['paths']:
            x,n=self.path(p)
            atoms.extend(x)
            names.extend(n)
        if root['map']:
            refs=[at(self.books.get('ref_name',[]),n) for n in names]
            need(len(refs)==len(atoms)==len(set(refs)),'INVALID_NAMED_DEPENDENCY')
            direct=dict(zip(refs,atoms,strict=True))
        else:
            need(not names,'NAMED_LOCATOR_IN_SEQUENCE')
            direct=atoms
        derived={}
        for i in root['derived']:
            record=at(self.tables['derived'],i)
            month=at(self.atoms,record['month'])
            need(month not in derived,'DUPLICATED_MONTH_NODE')
            derived[month]=[at(self.atoms,j) for j in accumulate(record['leaves'])]
        return direct,derived

    @lru_cache(maxsize=128)
    def state_list(self,x):
        run=at(self.tables['states'],x)
        out=[]
        for i,n in zip(run['labels'],run['lengths'],strict=True):
            need(0<n<=2_000_000,'INVALID_DEPENDENCY_STATE_RUN')
            out.extend([at(self.books.get('state_label',[]),i)]*n)
        return out

    def rows(self):
        for row in self.tables['facts']:
            out={}
            for name in ('source','reason','clock','envelope'):
                fields=at(self.books[name],row[name])
                need(type(fields)is dict and not (out.keys()&fields.keys()),'DUPLICATED_WIRE_FIELD')
                out.update(fields)
            val=fvalue(row['raw_bits'])
            direct,derived=self.graph(row['root'])
            out.update(native_security_id=row['native'],security_id=f"SHARADAR:{row['native']}",
                       period_id=str(row['period']),raw=val,raw_value=val,state=at(STATES,row['state']),
                       dependency_locators=direct,physical_month_dependencies=derived)
            if row['dependency_states'] is not None:
                out['dependency_states']=self.state_list(row['dependency_states'])
            yield out
