"""D107 lossless fiscal envelope and ordered dependency Parquet codec."""
import ast
import hashlib
import json
from pathlib import Path
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
A66=H.parent/'A_正式月度61网格与列式原型_v66/compact_codec.py'
INTERN_PIN='06d72c319a5d9eb774be3461b6d316d605f90e0bc78b41bc4da5db0747ba1dff'
PROJECTED=(
    'security_id','source_id','period_id','component_id','source_version','project_version','state',
    'raw_kind','unit_basis','signal_available_at','latest_input_available_at','actual_published_at',
    'actual_available_at','raw_exact','raw_numerator','raw_denominator','raw_value',
)
ROOTS=(
   ('used_path',('used',)),
   ('ary_path',('details','branches','ARY','used')),
   ('arq_path',('details','branches','ARQ','used')),
)
KEY=('security_id','source_id','period_id','component_id')
UINT=pa.uint32()
WIRE=pa.binary()
ORDER=pa.list_(UINT)
SCHEMAS={
 'facts':pa.schema([*(pa.field(x,pa.string()) for x in PROJECTED),
        pa.field('present',UINT,nullable=False),pa.field('envelope',UINT,nullable=False),
        *(pa.field(name,UINT) for name,_ in ROOTS)]),
 'envelopes':pa.schema([('wire',WIRE)]),
 'leaves':pa.schema([('wire',WIRE),('source_ref',UINT)]),
 'refs':pa.schema([('wire',WIRE),('version_path',UINT)]),
 'versions':pa.schema([('wire',WIRE)]),
 'leaf_paths':pa.schema([('ids',ORDER)]),
 'version_paths':pa.schema([('ids',ORDER)]),
}
VERSION='D107_FISCAL_TYPED_ORDERED_ENVELOPE_V1'


def require(cond,message):
    if not cond:
        raise ValueError(message)


def wire(obj):
    return json.dumps(obj,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def line(obj):
    return wire(obj)+b'\n'


def intern_factory():
    body=A66.read_bytes()
    require(hashlib.sha256(body).hexdigest()==INTERN_PIN,'D107_EXACT_A66_INTERN')
    t=ast.parse(body)
    nodes=[n for n in t.body if isinstance(n,ast.ClassDef) and n.name=='Intern']
    require(len(nodes)==1,'D107_ONE_INTERN_CLASS')
    m=ModuleType('_d107_ordered_intern')
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(A66),'exec'),m.__dict__)
    return m.Intern


Intern=intern_factory()


def parent_for(row,path):
    x=row
    for key in path[:-1]:
        if not isinstance(x,dict) or key not in x:
            return None
        x=x[key]
    return x if isinstance(x,dict) else None


def key(row):
    return tuple(row[a] for a in KEY)


class Encoder:
    def __init__(self,book=Intern):
        self.books={name:book() for name in SCHEMAS if name!='facts'}
        self.rows=[]

    def version(self,o):
        return self.books['versions'].add(wire(o))

    def ref(self,o):
        x=dict(o)
        vs=x.get('used_versions')
        ids=None
        if isinstance(vs,list):
            ids=self.books['version_paths'].add(tuple(self.version(v) for v in x.pop('used_versions')))
        return self.books['refs'].add((wire(x),ids))

    def leaf(self,o):
        require(type(o) is dict,'D107_DEPENDENCY_OBJECT')
        x=dict(o)
        ref=self.ref(x.pop('source_ref')) if type(x.get('source_ref')) is dict else None
        return self.books['leaves'].add((wire(x),ref))

    def add(self,r):
        # Preserve all keys not extracted. Path-local copies avoid mutating nested input.
        row=dict(r)
        details=row.get('details')
        if isinstance(details,dict):
            details=dict(details)
            row['details']=details
            if isinstance(details.get('branches'),dict):
                details['branches']={k:dict(v) if isinstance(v,dict) else v for k,v in details['branches'].items()}
        fact={}
        mask=0
        for i,k in enumerate(PROJECTED):
            if k in row:
                mask |= 1<<i
                fact[k]=row.pop(k)
                require(fact[k] is None or type(fact[k]) is str,'D107_PROJECTED_SCALAR_TYPE:'+k)
        for name,path in ROOTS:
            parent=parent_for(row,path)
            if parent is not None and isinstance(parent.get(path[-1]),list):
                deps=parent.pop(path[-1])
                fact[name]=self.books['leaf_paths'].add(tuple(self.leaf(d) for d in deps))
        fact['present']=mask
        fact['envelope']=self.books['envelopes'].add(wire(row))
        self.rows.append(fact)

    def tables(self):
        yield 'facts',pa.Table.from_pylist(self.rows,schema=SCHEMAS['facts'])
        for name,book in self.books.items():
            columns=list(zip(*book.rows,strict=True)) if name in ('leaves','refs') and book.rows else None
            if name not in ('leaves','refs'):
                columns=[book.rows]
            if columns is None:
                columns=[[],[]]
            schema=SCHEMAS[name]
            yield name,pa.Table.from_arrays([pa.array(c,type=f.type) for c,f in zip(columns,schema,strict=True)],schema=schema)


def write_tables(folder,encoder):
    folder.mkdir()
    for name,t in encoder.tables():
        pq.write_table(t,folder/(name+'.parquet'),compression='zstd',row_group_size=2048,
          use_dictionary=True,write_statistics=True)


def read_tables(folder,read=None):
    out={}
    for k,schema in SCHEMAS.items():
        p=folder/(k+'.parquet')
        f=pq.ParquetFile(pa.BufferReader(read(p))) if read is not None else pq.ParquetFile(p)
        t=f.read()
        require(t.schema.equals(schema),'D107_EXACT_PARQUET_SCHEMA:'+k)
        out[k]=t.to_pylist()
    return out


class Decoder:
    def __init__(self,tables):
        self.tables=tables
        self.versions=[json.loads(r['wire']) for r in tables['versions']]
        self.refs=[self.ref(r) for r in tables['refs']]
        self.leaves=[self.leaf(r) for r in tables['leaves']]

    def ref(self,data):
        r=json.loads(data['wire'])
        idx=data['version_path']
        if idx is not None:
            require('used_versions' not in r,'D107_VERSION_FIELD_COLLISION')
            row=self.tables['version_paths'][idx]
            r['used_versions']=[self.versions[i] for i in row['ids']]
        return r

    def leaf(self,data):
        o=json.loads(data['wire'])
        idx=data['source_ref']
        if idx is not None:
            require('source_ref' not in o,'D107_REF_FIELD_COLLISION')
            o['source_ref']=self.refs[idx]
        return o

    def expand(self,row):
        e=json.loads(self.tables['envelopes'][row['envelope']]['wire'])
        for i,k in enumerate(PROJECTED):
            if row['present']&(1<<i):
                require(k not in e,'D107_OUTPUT_ENV_COLLISION:'+k)
                e[k]=row[k]
        for name,path in ROOTS:
            if row[name] is not None:
                p=parent_for(e,path)
                require(p is not None and path[-1] not in p,'D107_PATH_ENV_COLLISION')
                p[path[-1]]=[self.leaves[v] for v in self.tables['leaf_paths'][row[name]]['ids']]
        return e

    def rows(self):
        for row in self.tables['facts']:
            yield self.expand(row)
