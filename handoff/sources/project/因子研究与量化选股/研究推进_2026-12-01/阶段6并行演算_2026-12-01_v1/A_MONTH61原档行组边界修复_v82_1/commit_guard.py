"""Validate complete A74 checkpoint contents before using them to skip computation."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import os
import re

import pyarrow as pa
import pyarrow.parquet as pq

VERSION='A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1'
MIB=2**20
MAX_CONTROL=64*MIB
MAX_OWNED_PART=64*MIB
_HEX=re.compile('[0-9a-f]{64}')


def require(ok,message):
    if not ok:
        raise ValueError(message)


def wire(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def digest(data):
    return sha256(data).hexdigest()


def valid_digest(v):
    return type(v) is str and _HEX.fullmatch(v) is not None


def regular(path):
    require(path.is_absolute() and path.resolve()==path and path.is_file(),'CHECKPOINT_PATH_NOT_CANONICAL_OR_MISSING:'+str(path))
    return path.stat()


class CommitVerifier:
    def __init__(self,codec,geo,implementation_sha,launcher_sha,runtime_sha,origin,identity,rss,rss_cap_bytes,
                 overlay_natives):
        require(all(map(valid_digest,(implementation_sha,launcher_sha,runtime_sha,identity))),'CHECKPOINT_IDENTITY_FORMAT')
        require(type(rss_cap_bytes) is int and rss_cap_bytes>0,'CHECKPOINT_RSS_CAP_FORMAT')
        self.codec,self.geo,self.build,self.launcher=codec,geo,implementation_sha,launcher_sha
        self.origin,self.identity,self.rss,self.rss_cap=origin,identity,rss,rss_cap_bytes
        self.runtime_sha=runtime_sha
        self.overlay_natives=frozenset(overlay_natives)
        self.required=set(codec.SCHEMAS)-{'coordinates'}
        self.control_bytes=0
        self.owned_bytes=0
        self.paths=[]

    def version_fields(self):
        return dict(commit_schema_version=VERSION,commit_verifier_sha256=self.build,
                    checkpoint_launcher_sha256=self.launcher,checkpoint_runtime_config_sha256=self.runtime_sha,
                    codec_schema_version=self.codec.VERSION)

    def check_rss(self):
        peak=self.rss()
        require(peak<self.rss_cap,f'CHECKPOINT_RSS_CAP: peak_rss_bytes={peak} limit_bytes={self.rss_cap}')

    def read_control(self,path):
        p=regular(path)
        require(self.control_bytes+p.st_size<=MAX_CONTROL and p.st_size<=MIB,'CHECKPOINT_CONTROL_CAP')
        b=path.read_bytes()
        self.control_bytes+=len(b)
        require(len(b)==p.st_size and path.stat().st_mtime_ns==p.st_mtime_ns,'CHECKPOINT_CONTROL_CHANGED')
        return json.loads(b)

    def table(self,path,entry,kind):
        require(type(entry) is dict and entry.get('path')==str(path) and
                type(entry.get('bytes')) is int and 0<entry['bytes']<=MAX_OWNED_PART
                and valid_digest(entry.get('sha256')),'CHECKPOINT_EXACT_FILE_REFERENCE:'+kind)
        before=regular(path)
        require(before.st_size==entry['bytes'],'CHECKPOINT_FILE_SIZE:'+kind)
        with path.open('rb',buffering=0) as f:
            opened=os.fstat(f.fileno())
            require((opened.st_dev,opened.st_ino,opened.st_size,opened.st_mtime_ns)==
                    (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns),'CHECKPOINT_OPENED_FILE_CHANGED')
            b=f.read(entry['bytes']+1)
        self.owned_bytes+=len(b)
        after=path.stat()
        require(len(b)==entry['bytes'] and digest(b)==entry['sha256'] and
                (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)==
                (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns),'CHECKPOINT_FILE_SHA_OR_STAT:'+kind)
        self.paths.append(str(path))
        q=pq.ParquetFile(pa.BufferReader(b))
        require(q.schema_arrow.equals(self.codec.SCHEMAS[kind],check_metadata=True),
                'CHECKPOINT_TABLE_SCHEMA:'+kind)
        t=q.read(use_threads=False)
        self.check_rss()
        return t

    def verify(self,folder,phase,node):
        require(phase in ('H1','H2') and folder.name==f'{phase}_{node["sequence"]:02d}',
                'CHECKPOINT_PART_NAME')
        c=self.read_control(folder/'commit.json')
        require(type(c) is dict and all(c.get(k)==v for k,v in self.version_fields().items()),
                'CHECKPOINT_VERSION_MISMATCH_LEGACY_OR_STALE')
        require(c.get('identity')==self.identity and type(c.get('keys')) is int and
                c['keys']==node['keys'] and c.get('key_sha256')==node['expected_canonical_key_sha256'] and
                c.get('phase')==phase and c.get('part')==folder.name,'CHECKPOINT_RUN_IDENTITY_AND_KEY_CLAIM')
        require(c.get('complete_wire_match') is True and c.get('no_intermediate_gzip') is True and
                c.get('result_origin')==self.origin and valid_digest(c.get('plain_sha256')),
                'CHECKPOINT_COMPLETION_OR_ORIGIN')
        files=c.get('files')
        refs=c.get('coordinate_pins')
        owners=node['native_ids']
        require(type(files) is dict and set(files)==self.required,'CHECKPOINT_REQUIRED_RESULT_TABLES')
        require(type(owners) is list and owners and len(set(owners))==len(owners) and
                type(refs) is list and len(refs)==len(owners),'CHECKPOINT_REQUIRED_NATIVE_COORDINATES')

        content={}
        expected_owners=set(owners)
        coords=[]
        side_root=folder.parent.parent/'native_coordinates'
        for native,ref in zip(owners,refs,strict=True):
            path=side_root/f'{native}.parquet'
            t=self.table(path,ref,'coordinates')
            require(self.read_control(path.with_suffix('.json'))==ref,'CHECKPOINT_COORDINATE_RECEIPT')
            values=t.to_pylist()
            namespace=2 if native in self.overlay_natives else 1
            require(all(r['native']==native and r['namespace']==namespace for r in values),
                    'CHECKPOINT_COORDINATE_NATIVE_OR_NAMESPACE')
            coords.extend(values)
        for name,entry in files.items():
            t=self.table(folder/(name+'.parquet'),entry,name)
            if name=='facts':
                require(len(t)==node['keys'] and set(t['native'].to_pylist())==expected_owners,'CHECKPOINT_FACTS_COUNT_AND_NATIVE_AXIS')
            content[name]=t.to_pylist()
            self.check_rss()

        reread=self.codec.Decoder(dict(coordinates=coords,**content),self.geo)
        seen=set()
        counts=Counter()
        plain=sha256()
        try:
            for row in reread.rows():
                key=self.codec.row_key(row)
                require(key not in seen and key[1] in expected_owners and
                        row.get('typed_supply_manifest_hash')==self.identity and row.get('origin')==self.origin and
                        row.get('commit_schema_version')==VERSION,'CHECKPOINT_DECODED_WIRE_IDENTITY')
                seen.add(key)
                counts[row['state']]+=1
                plain.update(wire(row)+b'\n')
        finally:
            reread.graph.cache_clear()
            reread.path.cache_clear()
            reread.state_list.cache_clear()
        require(len(seen)==node['keys'] and digest(wire(sorted(seen)))==node['expected_canonical_key_sha256']
                and dict(counts)==c.get('states') and plain.hexdigest()==c['plain_sha256'],'CHECKPOINT_COMPLETE_WIRE')
        return c
