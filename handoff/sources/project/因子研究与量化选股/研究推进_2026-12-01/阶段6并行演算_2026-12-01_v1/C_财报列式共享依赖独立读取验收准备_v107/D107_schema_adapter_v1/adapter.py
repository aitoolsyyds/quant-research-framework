"""Independent reader for the published D107 schema. No producer imports."""
from copy import deepcopy
from functools import lru_cache
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
try:
    from reader_core import read_wire
finally:
    sys.path.pop(0)

VERSION='D107_FISCAL_TYPED_ORDERED_ENVELOPE_V1'
TYPES={'binary':pa.binary(),'string':pa.string(),'uint32':pa.uint32(),
       'list<item: uint32>':pa.list_(pa.uint32())}

def require(ok,reason):
    if not ok:
        raise ValueError(reason)

def table_from_buffer(blob,fields):
    pf=pq.ParquetFile(pa.BufferReader(blob))
    wanted=pa.schema([pa.field(x['name'],TYPES[x['type']],nullable=x['nullable']) for x in fields])
    require(pf.schema_arrow.equals(wanted),'PARQUET_SCHEMA_MISMATCH')
    return pf

def insert_at(obj,parts,value):
    for name in parts[:-1]:
        require(name in obj and type(obj[name]) is dict,'DEPENDENCY_PARENT_NOT_AN_OBJECT')
        obj=obj[name]
    require(parts[-1] not in obj,'DUPLICATE_RECONSTRUCTED_FIELD')
    obj[parts[-1]]=value

class Partition:
    def __init__(self,schema,buffers,max_support_decoded=256<<20):
        require(schema['version']==VERSION and set(buffers)==set(schema['tables']),'WRONG_CODEC_OR_TABLE_SET')
        self.schema=schema
        self.book={}
        self.version=lru_cache(maxsize=128)(self.version)
        self.ref=lru_cache(maxsize=128)(self.ref)
        self.leaf=lru_cache(maxsize=256)(self.leaf)
        self.projected=tuple(schema['presence_bit_order'])
        require(self.projected==tuple(schema['projected']) and len(set(self.projected))==len(self.projected),
                'DUPLICATE_OR_OUT_OF_ORDER_PRESENCE_BITS')
        size=0
        self.facts=None
        for name,blob in buffers.items():
            pf=table_from_buffer(blob,schema['tables'][name])
            if name=='facts':
                self.facts=pf
            else:
                # Keep Arrow columns rather than building Python dictionaries for all nodes.
                conservative=sum(pf.metadata.row_group(i).total_byte_size for i in range(pf.num_row_groups))
                require(size+conservative<=max_support_decoded,'PARTITION_SUPPORT_DECODE_CAP')
                t=pf.read(use_threads=False)
                size+=t.nbytes
                require(size<=max_support_decoded,'PARTITION_SUPPORT_DECODE_CAP')
                self.book[name]=t
        self.support_decoded_bytes=size

    def record(self,table,index):
        t=self.book[table]
        require(type(index) is int and 0<=index<t.num_rows,'INVALID_'+table.upper()+'_REFERENCE')
        return {name:t[name][index].as_py() for name in t.column_names}

    def obj(self,raw):
        require(isinstance(raw,bytes),'WRONG_OBJECT_WIRE_TYPE')
        result=read_wire(raw)
        require(type(result) is dict,'WRONG_OBJECT_WIRE_SHAPE')
        return result

    def version(self,index):
        return self.obj(self.record('versions',index)['wire'])

    def ref(self,index):
        x=self.record('refs',index)
        out=self.obj(x['wire'])
        if (path:=x['version_path']) is not None:
            ids=self.record('version_paths',path)['ids']
            require(isinstance(ids,list),'NULL_VERSION_PATH')
            insert_at(out,['used_versions'],[deepcopy(self.version(i)) for i in ids])
        return out

    def leaf(self,index):
        x=self.record('leaves',index)
        out=self.obj(x['wire'])
        if (ref:=x['source_ref']) is not None:
            insert_at(out,['source_ref'],deepcopy(self.ref(ref)))
        return out

    def row(self,physical):
        result=self.obj(self.record('envelopes',physical['envelope'])['wire'])
        mask=physical['present']
        require(type(mask) is int and 0<=mask<1<<len(self.projected),'PRESENCE_MASK_OUT_OF_RANGE')
        for i,name in enumerate(self.projected):
            require(name not in result,'PROJECTED_FIELD_ALREADY_IN_ENVELOPE')
            if mask&(1<<i):
                result[name]=physical[name]
            else:
                require(physical[name] is None,'UNMARKED_PHYSICAL_VALUE')
        for item in self.schema['root_paths']:
            value=physical[item['column']]
            if value is not None:
                ids=self.record('leaf_paths',value)['ids']
                require(isinstance(ids,list),'NULL_LEAF_PATH')
                insert_at(result,item['path'],[deepcopy(self.leaf(index)) for index in ids])
        return result

    def rows(self):
        for batch in self.facts.iter_batches(batch_size=4096,use_threads=False):
            for physical in batch.to_pylist():
                yield self.row(physical)

    def release_cache(self):
        for resolve in (self.version,self.ref,self.leaf):
            resolve.cache_clear()
