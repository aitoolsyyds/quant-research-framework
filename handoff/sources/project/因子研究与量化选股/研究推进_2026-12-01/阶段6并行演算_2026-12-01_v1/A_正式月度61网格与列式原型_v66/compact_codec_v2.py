"""Losslessly round-trip B53 feature values and expandable locator graphs."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import gzip
import io
import json
import math
import os
import struct
import time
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

from local_io import BOARD, CTL, HERE, ROOT, Inputs, MIB, canonical, ref, rss, save

B53=ROOT/'B_首批61跨日期真实公式试点_v53'
MANIFEST='516c1a5077a92daf54de7748e4e3f990ff1b8e3488bd17bcaa26ed1e068c52bd'
ACCEPT='61595758c38d92da92aec6ebdebab26b18951b474c569fb2cd7c88ce598508da'
STATE=('FINITE','SOURCE_NULL','HELD')
CHUNK=128
U=pa.uint32()
IDS_LIST=pa.list_(pa.field('element',U))
T=pa.timestamp('us',tz='UTC')
TEXT=pa.string()
SCHEMAS={
    'facts':pa.schema([('native_id',pa.int64()),('period',U),('source',U),('raw',pa.float64()),
        ('state',pa.uint8()),('reason',U),('scope',U),('dependencies',U),('latest_clock',T),
        ('signal_clock',T),('actual_published_at',T),('actual_available_at',T),('endpoint',pa.date32())]),
    'sources':pa.schema([('source_id',TEXT),('contract_json',TEXT)]),
    'reasons':pa.schema([('reason_json',TEXT)]),
    'scopes':pa.schema([('scope_json',TEXT)]),
    'atoms':pa.schema([('locator',TEXT)]),
    'ref_names':pa.schema([('ref_name',TEXT)]),
    'chunks':pa.schema([('atoms',IDS_LIST),('ref_names',IDS_LIST)]),
    'derived_months':pa.schema([('derived',U),('children',IDS_LIST)]),
    'roots':pa.schema([('is_ref_map',pa.bool_()),('chunks',IDS_LIST),('derived_groups',IDS_LIST)]),
}
DICTIONARY={
    'facts':['native_id','period','source','state','reason','scope','dependencies','latest_clock','signal_clock','endpoint'],
    'sources':['source_id'],'reasons':[],'scopes':[],'atoms':[],'ref_names':[],
    'chunks':[],'derived_months':[],'roots':[],
}
CONTRACT=('source_id','source_version','project_version','parameters','component_id','raw_kind',
          'unit_basis','input_role_units','input_basis','reference_vintage','FF3_is_boolean_only','RF_role')
REASON=('reason','status','held_reasons','known_null_reason')
SCOPE=('origin','factor_input_origin','assumed_model_id','source_file_id','source_snapshot_id','physical_locator_convention','purpose')
KEY=('source_id','native_security_id','period_id','component_id')


class Intern:
    def __init__(self):
        self.rows=[]
        self.lookup={}

    def add(self,value):
        if value not in self.lookup:
            self.lookup[value]=len(self.rows)
            self.rows.append(value)
        return self.lookup[value]


def choose(row,fields):
    return {k:row[k] for k in fields if k in row}


def timepoint(text):
    if text is None:
        return None
    t=datetime.fromisoformat(text)
    if t.utcoffset() is None:
        raise ValueError('CLOCK_TZ_REQUIRED')
    return t.astimezone(timezone.utc)


def clock_text(at):
    return None if at is None else at.isoformat()


def hexfloat(f):
    return struct.pack('>d',f).hex() if f is not None else None


def contract(row):
    return choose(row,CONTRACT)


def projection(row):
    """Exact fields in the comparison denominator; keep the source's list/map."""
    pub={k:clock_text(timepoint(row[k])) for k in ('latest_input_available_at','signal_available_at',
                                                 'actual_published_at','actual_available_at')}
    return dict(contract=contract(row),reason=choose(row,REASON),scope=choose(row,SCOPE),
                security_id=row['security_id'],native_security_id=row['native_security_id'],period_id=row['period_id'],
                observation_endpoint=row['observation_endpoint'],state=row['state'],
                raw64=hexfloat(row['raw_value']),clocks=pub,dependency_locators=row['dependency_locators'],
                physical_month_dependencies=row['physical_month_dependencies'])


def expanded(direct,groups):
    values=list(direct.values()) if type(direct) is dict else direct
    return {leaf for loc in values for leaf in groups.get(loc,[loc])}


class Codec:
    def __init__(self):
        self.facts=[]
        self.sources=Intern()
        self.reasons=Intern()
        self.scopes=Intern()
        self.atoms=Intern()
        self.ref_names=Intern()
        self.chunks=Intern()
        self.derived_months=Intern()
        self.roots=Intern()
        self.per_source={}

    def graph(self,row):
        direct=row['dependency_locators']
        groups=row['physical_month_dependencies']
        assert type(direct) in {dict,list} and type(groups) is dict
        is_map=type(direct) is dict
        index_names=tuple(self.ref_names.add(k) for k in direct) if is_map else ()
        paths=tuple(direct.values() if is_map else direct)
        assert all(type(x)is str and x for x in paths)
        assert set(groups)<=set(paths)
        idx=tuple(self.atoms.add(x) for x in paths)
        chunks=tuple(self.chunks.add((idx[i:i+CHUNK],index_names[i:i+CHUNK]))
                     for i in range(0,len(idx),CHUNK))
        derived=[]
        for loc,leaves in sorted(groups.items()):
            assert leaves and all(type(v)is str and v for v in leaves)
            derived.append(self.derived_months.add((self.atoms.add(loc),tuple(self.atoms.add(x) for x in leaves))))
        return self.roots.add((is_map,chunks,tuple(derived)))

    def add(self,row):
        from datetime import date
        source=row['source_id']
        v=row['raw_value']
        pid=row['native_security_id']
        assert row['security_id']==f'SHARADAR:{pid}' and type(pid)is int and pid>0
        assert row['origin']==row['factor_input_origin']=='REAL'
        assert row['state'] in STATE and row['raw_kind']=='float64'
        assert (row['state']=='FINITE')==(type(v)is float and math.isfinite(v))
        assert row['actual_published_at'] is row['actual_available_at'] is None and row.get('score') is None
        assert row['component_id']=='raw'
        meta=canonical(contract(row)).decode()
        assert self.per_source.setdefault(source,meta)==meta
        signal=timepoint(row['signal_available_at'])
        latest=timepoint(row['latest_input_available_at'])
        assert signal and (latest is None or latest<=signal) and (v is None or latest is not None)
        self.facts.append(dict(native_id=pid,period=int(row['period_id']),source=self.sources.add((source,meta)),
             raw=v,state=STATE.index(row['state']),reason=self.reasons.add(canonical(choose(row,REASON)).decode()),
             scope=self.scopes.add(canonical(choose(row,SCOPE)).decode()),dependencies=self.graph(row),
             latest_clock=latest,signal_clock=signal,actual_published_at=None,actual_available_at=None,
             endpoint=date.fromisoformat(row['observation_endpoint'])))

    def records(self):
        return dict(facts=self.facts,
            sources=[dict(source_id=s,contract_json=v) for s,v in self.sources.rows],
            reasons=[dict(reason_json=v) for v in self.reasons.rows],
            scopes=[dict(scope_json=v) for v in self.scopes.rows],
            atoms=[dict(locator=v) for v in self.atoms.rows],
            ref_names=[dict(ref_name=v) for v in self.ref_names.rows],
            chunks=[dict(atoms=a,ref_names=n) for a,n in self.chunks.rows],
            derived_months=[dict(derived=a,children=c) for a,c in self.derived_months.rows],
            roots=[dict(is_ref_map=r,chunks=c,derived_groups=d) for r,c,d in self.roots.rows])


def encode(folder,codec):
    out={}
    for name,records in codec.records().items():
        path=folder/(name+'.parquet')
        table=pa.Table.from_pylist(records,schema=SCHEMAS[name])
        with path.open('xb') as f:
            pq.write_table(table,f,compression='zstd',compression_level=6,use_dictionary=DICTIONARY[name],
                           write_statistics=(name=='facts'),row_group_size=32768)
            f.flush()
            os.fsync(f.fileno())
        out[name]=dict(rows=len(records),arrow_nbytes=table.nbytes,**ref(path))
    return out


def decode(folder):
    db={}
    for name in SCHEMAS:
        path=folder/(name+'.parquet')
        t=pq.read_table(path,use_threads=False)
        assert SCHEMAS[name].equals(t.schema,check_metadata=True),name
        db[name]=t.to_pylist()
    return db


def restore(db,row):
    atoms=db['atoms']
    root=db['roots'][row['dependencies']]
    parts=[db['chunks'][j] for j in root['chunks']]
    path=[atoms[j]['locator'] for chunk in parts for j in chunk['atoms']]
    if root['is_ref_map']:
        names=[db['ref_names'][i]['ref_name'] for c in parts for i in c['ref_names']]
        assert len(set(names))==len(path)==len(names)
        direct=dict(zip(names,path,strict=True))
    else:
        assert all(not chunk['ref_names'] for chunk in parts)
        direct=path
    groups={}
    for gid in root['derived_groups']:
        g=db['derived_months'][gid]
        locator=atoms[g['derived']]['locator']
        assert locator not in groups
        groups[locator]=[atoms[j]['locator'] for j in g['children']]
    metadata=db['sources'][row['source']]
    c=json.loads(metadata['contract_json'])
    assert metadata['source_id']==c['source_id']
    latest=row['latest_clock']
    signal=row['signal_clock']
    assert not latest or latest<=signal
    return dict(contract=c,reason=json.loads(db['reasons'][row['reason']]['reason_json']),
       scope=json.loads(db['scopes'][row['scope']]['scope_json']),security_id=f"SHARADAR:{row['native_id']}",
       native_security_id=row['native_id'],period_id=str(row['period']),observation_endpoint=row['endpoint'].isoformat(),
       state=STATE[row['state']],raw64=hexfloat(row['raw']),
       clocks=dict(latest_input_available_at=clock_text(latest),signal_available_at=clock_text(signal),
                   actual_published_at=clock_text(row['actual_published_at']),actual_available_at=clock_text(row['actual_available_at'])),
       dependency_locators=direct,physical_month_dependencies=groups)


def artificial_float_boundaries():
    values=[None,-0.0,0.0,math.nextafter(0,1),-1.25,math.pi]
    sink=pa.BufferOutputStream()
    pq.write_table(pa.table({'raw':pa.array(values,type=pa.float64())}),sink,compression='zstd',use_dictionary=[])
    back=pq.read_table(pa.BufferReader(sink.getvalue()),use_threads=False)['raw'].to_pylist()
    assert [hexfloat(v) for v in values]==[hexfloat(v) for v in back]
    return len(values)


def fingerprint(p):
    content=canonical(p)
    leaves=expanded(p['dependency_locators'],p['physical_month_dependencies'])
    return dict(row=sha256(content).hexdigest(),leaf=sha256(canonical(sorted(leaves))).hexdigest(),
        leaf_count=len(leaves),latest=p['clocks']['latest_input_available_at'],raw64=p['raw64'],serialized=content)


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    started=time.monotonic()
    assert not (HERE/'prototype_parts_v2').exists(),'OWNED_OUTPUT_EXISTS_NO_AUTOREOPEN'
    reads=Inputs(dict(control=64*MIB,b53_outputs=4*MIB))
    expected={}
    encoded={}
    codec=Codec()
    stages={}
    stage='control'
    try:
        stats=artificial_float_boundaries()
        for name,expected_schema in SCHEMAS.items():
            body=pa.BufferOutputStream()
            pq.write_table(pa.Table.from_pylist([],schema=expected_schema),body)
            after=pq.read_schema(pa.BufferReader(body.getvalue()))
            assert expected_schema.equals(after,check_metadata=True),name
        accept=reads.load(CTL/'B53首批61真实计算独立中控验收_v1.json',ACCEPT)
        assert accept['producer_manifest']==MANIFEST and accept['keys']==987 and accept['mismatches']==0
        m={r['relative_path']:r for r in reads.load(B53/'delivery_manifest.json',MANIFEST)['files']}
        run_rel='computed_pilot_v1/result_manifest.json'
        run=reads.load(B53/run_rel,m[run_rel])
        assert run['pid']==82603 and run['actual_keys']==987 and len(run['parts'])==4
        same_scope_gzip=io.BytesIO()
        stages['control_seconds']=time.monotonic()-started
        stage='parse'
        t=time.monotonic()
        statuses=Counter()
        parts=[]
        with gzip.GzipFile(fileobj=same_scope_gzip,mode='wb',mtime=0,compresslevel=6) as same_scope:
            for part in run['parts']:
                n=part['batch']
                assert n in {'201001','201801','202012','202512'} and part['path']==n+'.jsonl.gz'
                commit='computed_pilot_v1/'+n+'.commit.json'
                assert reads.load(B53/commit,m[commit])==part
                rel='computed_pilot_v1/'+part['path'];pin=m[rel]
                assert (pin['bytes'],pin['sha256'])==(part['compressed_bytes'],part['compressed_sha256'])
                buf=reads.read(B53/rel,pin,'b53_outputs')
                keys=[]
                text=0
                plain=sha256()
                with gzip.GzipFile(fileobj=io.BytesIO(buf),mode='rb') as gz:
                    for line in gz:
                        text+=len(line)
                        assert text<=part['plain_bytes']
                        plain.update(line)
                        row=json.loads(line)
                        key=tuple(row[k] for k in KEY)
                        assert key not in expected and key[2]==n
                        keys.append(key)
                        p=projection(row)
                        fp=fingerprint(p)
                        same_scope.write(fp.pop('serialized')+b'\n')
                        expected[key]=fp
                        codec.add(row)
                        statuses[p['state']]+=1
                assert plain.hexdigest()==part['plain_sha256'] and text==part['plain_bytes'] and len(keys)==part['row_count']
                assert sha256(canonical(keys)).hexdigest()==part['complete_keys_sha256']
                parts.append(dict(period=n,compressed_bytes=len(buf),plain_bytes=text,keys=len(keys)))
                print(json.dumps(dict(stage='A66_B53_EXACT_PART_IO',pid=os.getpid(),period=n,keys=len(keys)),ensure_ascii=False),flush=True)
        assert len(expected)==987 and len(codec.sources.rows)==61 and statuses==accept['states']
        assert sum(x['leaf_count'] for x in expected.values())==accept['expanded_leafset_cumulative_perrow']
        stages['parse_and_pack_seconds']=time.monotonic()-t
        save('owned_source_fingerprints.json',dict(scope='Projected core semantics of exact B53 four parts',
             source_parts=parts, rows=[[list(k),r] for k,r in sorted(expected.items())],
             same_semantics_gzip_bytes=len(same_scope_gzip.getvalue())))
        stage='write'
        folder=HERE/'prototype_parts_v2'
        folder.mkdir()
        t=time.monotonic()
        encoded=encode(folder,codec)
        stages['parquet_encode_and_fsync_seconds']=time.monotonic()-t
        stage='readback'
        t=time.monotonic()
        db=decode(folder)
        checks=Counter()
        byperiod={}
        seen=set()
        for row in db['facts']:
            raw=restore(db,row)
            c=raw['contract']
            key=(c['source_id'],raw['native_security_id'],raw['period_id'],c['component_id'])
            assert key not in seen and key in expected
            seen.add(key)
            p=fingerprint(raw)
            p.pop('serialized')
            for field in ('row','raw64','leaf','leaf_count','latest'):
                assert p[field]==expected[key][field],(key,field)
                checks[field]+=1
            ag=byperiod.setdefault(key[2],Counter())
            ag['keys']+=1
            ag['leaf_mentions']+=p['leaf_count']
        assert seen==set(expected)
        stages['parquet_readback_and_exact_checks_seconds']=time.monotonic()-t
        assert rss()<=1024*MIB
        size=sum(v['bytes'] for v in encoded.values())
        assert size<=12*MIB
        first=json.loads((HERE/'codec_failure.json').read_text())
        prior=[x for x in first['readset'] if x['role']=='b53_outputs']
        current=[x for x in reads.reads if x['role']=='b53_outputs']
        assert [(x['path'],x['sha256']) for x in prior]==[(x['path'],x['sha256']) for x in current]
        result=dict(source_recovery=dict(
             prior_pid=first['pid'],prior_native_exit=1,prior_terminal_tool='6e2e93',
             prior_stage=first['stage'],cause='PyArrow expected list child item; Parquet reconstructs element.',
             identical_four_frozen_parts_reopened_once_in_recovery=True,cumulative_input_bytes=sum(x['bytes'] for x in prior+current),
             retained_old_parts='prototype_parts',after_recovery_recheck_requires_only_local_fingerprints=True),
             status='PASS_B53_REAL_987_COLUMNAR_LOSSLESS_PROTOTYPE',pid=os.getpid(),actual_exit=0,
             rows=len(seen),sources=len(codec.sources.rows),state_counts=statuses,checks=checks,by_period=byperiod,
             source_full_gzip_bytes=sum(x['compressed_bytes'] for x in parts),source_full_plain_bytes=sum(x['plain_bytes'] for x in parts),
             same_semantics_jsonl_gzip_bytes=len(same_scope_gzip.getvalue()),parquet_total_bytes=size,parts=encoded,original_part_stats=parts,
             timings=stages,derived_leaf_scope='Original exact P/ABSENT/public locators, ordered direct sequences or named reference maps, and each monthly expansion retained in full.',
             maxclock_scope='Per-key adopted UTC max preserved exactly and bounded by signal. Independent original max proof is A65; B53 carries no original per-quote clocks, so no per-leaf clock replay here.',
             exact_bits_fixture_rows=stats,total_leaf_mentions=sum(x['leaf_count'] for x in expected.values()),
             business_fields=list(CONTRACT)+list(REASON)+list(SCOPE),original_factor_execution=0,raw_quote_open_count=0,
             labels=0,effects=0,source_reads=reads.reads,peak_rss_bytes=rss(),reads_role_bytes=reads.counts,threads=2,
             measurement_scope='Single native encode and readback (hot local filesystem) on B53 987; no full-run speed estimate.')
        save('codec_result.json',result)
        print(json.dumps({'stage':'A66_CODEC_PASS','pid':os.getpid(),'keys':len(seen),'bytes':size,
                         'exact_leaf_mentions':result['total_leaf_mentions'],'rss':rss()},ensure_ascii=False),flush=True)
    except BaseException:
        save('codec_failure_v2.json',dict(pid=os.getpid(),stage=stage,readset=reads.reads,output_files=encoded,
             traceback=traceback.format_exc(),no_automatic_source_reopen=True))
        raise


if __name__=='__main__':
    main()
