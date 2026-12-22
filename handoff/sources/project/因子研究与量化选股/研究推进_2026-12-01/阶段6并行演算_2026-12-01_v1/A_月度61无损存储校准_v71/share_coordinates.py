"""Share one coordinate table across A71's owned year parts and reverify the wire."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
import time

import pyarrow as pa

from codec import CARRIER_NAMES, Decoder, SCHEMAS, parquet_table, restore_table, row_key, need
from run_codec import H, PRODUCTION, CAP, canonical, digest, identity, limits, record, rss, synchronize

STAGING=H/'shared_coordinates_staging_v1'
FINAL=H/'shared_coordinates_v1'


def doc(path):
    return json.loads(path.read_bytes())


def main():
    started=time.monotonic()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    need(not STAGING.exists() and not FINAL.exists(),'EXISTING_SHARED_ATTEMPT')
    p=doc(PRODUCTION/'runtime.json')
    need((H/'native.exit').read_text().strip()=='0' and p['full_wire_keys']==16287,'COMPLETE_A71_BASE_CODEC_REQUIRED')
    binding_path=PRODUCTION/'format_contract.json'
    binding_bytes=binding_path.read_bytes()
    binding=json.loads(binding_bytes)
    old_reads=p['read_categories']['input']+p['encoded_table_bytes']
    current=[]
    manifests={}
    phases={}
    STAGING.mkdir()

    def read_artifact(path,name,pin):
        before=identity(path)
        new_total=sum(x['bytes'] for x in current)
        need(before[2]==pin['bytes'] and old_reads+new_total+before[2]<=CAP['input'],'CUMULATIVE_NUMERIC_ENCODED_READ_CAP')
        b=path.read_bytes()
        item=dict(path=str(path),bytes=len(b),sha256=digest(b),opens=1)
        current.append(item)
        need(identity(path)==before and item['sha256']==pin['sha256'],'OWNED_TABLE_IDENTITY')
        table=restore_table(path,name,b)
        need(len(table)==pin['rows'],'OWNED_TYPED_TABLE_COUNT')
        return table.to_pylist()

    try:
        consolidated={}
        phase_start=time.monotonic()
        for folder in sorted((PRODUCTION/'committed').iterdir()):
            c=doc(folder/'commit.json')
            need(c['status']=='COMMITTED_LOSSLESS_FULL_WIRE','COMMITTED_YEAR_REQUIRED')
            manifests[folder.name]=c
            pin=c['tables']['coordinates']
            for r in read_artifact(folder/pin['path'],'coordinates',pin):
                k=(r['namespace'],r['carrier'])
                v=tuple(r)
                need(v==CARRIER_NAMES,'EXACT_COORDINATE_COLUMN_ORDER')
                value=tuple(r[f] for f in CARRIER_NAMES[2:])
                need(consolidated.setdefault(k,value)==value,'CONFLICTING_CROSS_YEAR_COORDINATE')
            limits()
        rows=[dict(zip(CARRIER_NAMES,(ns,co,*consolidated[ns,co]),strict=True)) for ns,co in sorted(consolidated)]
        del consolidated
        shared=parquet_table(STAGING/'coordinates.parquet','coordinates',rows,limits()-2**20)
        del rows
        phases['owned_coordinate_union_and_write_s']=time.monotonic()-phase_start
        shared_records=read_artifact(STAGING/'coordinates.parquet','coordinates',shared)
        verify_started=time.monotonic()
        years={}
        for year,c in manifests.items():
            folder=PRODUCTION/'committed'/year
            retained={name:pin for name,pin in c['tables'].items() if name!='coordinates'}
            bundle={'coordinates':shared_records}
            for name,pin in retained.items():
                bundle[name]=read_artifact(folder/pin['path'],name,pin)
            parser=Decoder(bundle,binding)
            rawsha=sha256()
            length=0
            keys=set()
            states=Counter()
            try:
                for row in parser.rows():
                    k=row_key(row)
                    need(k not in keys and k[0][:4]==year,'SHARED_DECODE_KEY_DRIFT')
                    keys.add(k)
                    raw=canonical(row)+b'\n'
                    rawsha.update(raw)
                    length+=len(raw)
                    states[row['state']]+=1
            finally:
                parser.graph.cache_clear()
                parser.state_list.cache_clear()
                parser.path.cache_clear()
            proof=dict(keys=len(keys),state_counts=dict(states),plain_sha256=rawsha.hexdigest(),
                       key_sha256=digest(canonical(sorted(keys))),uncompressed_bytes=length)
            need(proof==c['proof'],'SHARED_COORDINATE_FULL_WIRE_SHA_MISMATCH')
            years[year]=dict(proof=proof,retained={k:dict(v,absolute_path=str(folder/v['path'])) for k,v in retained.items()})
            del parser,bundle
            limits()
            print(json.dumps(dict(stage='A71_SHARED_COORDINATES_YEAR_VERIFIED',pid=os.getpid(),
                       year=year,keys=proof['keys'],plain_sha256=proof['plain_sha256'])),flush=True)
        phases['shared_full_wire_verify_s']=time.monotonic()-verify_started
        pack_bytes=sum(v['bytes'] for y in years.values() for v in y['retained'].values())+shared['bytes']
        actual=sum(x['bytes'] for x in current)
        need(old_reads+actual<=CAP['input'] and sum(y['proof']['keys'] for y in years.values())==16287 and limits()>0,
             'EXACT_SHARED_TOTALS')
        record(STAGING/'commit.json',dict(status='A71_SHARED_COORDINATE_CANDIDATE_FULL_WIRE_EXACT',
             pid=os.getpid(),run_id=p['run_id'],coordinate_union=shared,old_coordinate_rows=sum(
                 c['tables']['coordinates']['rows'] for c in manifests.values()),
             effective_encoded_bundle_bytes=pack_bytes,source_format_contract=dict(path=str(binding_path),
                 bytes=len(binding_bytes),sha256=digest(binding_bytes)),
             years=years,measurements=phases,once_owned_numeric_reads=current,
             actual_owned_read_bytes=actual,cumulative_numeric_read_bytes_including_base_and_owned_verification=old_reads+actual,
             elapsed_s=time.monotonic()-started,rss_bytes=rss(),original_gzip_reopens=0,C76_coordinate_reopens=0,formula_calls=0))
        os.rename(STAGING,FINAL)
        synchronize(H)
        print(json.dumps(dict(stage='A71_SHARED_COORDINATE_CANDIDATE_COMPLETE',pid=os.getpid(),
                     effective_encoded_bundle_bytes=pack_bytes,shared_unique_rows=shared['rows'],
                     elapsed_s=time.monotonic()-started,rss_bytes=rss(),all_numeric_bytes=old_reads+actual)),flush=True)
    except BaseException:
        import traceback
        record(STAGING/'failed.json',dict(pid=os.getpid(),owned_numeric_reads=current,exception=traceback.format_exc(),
               elapsed_s=time.monotonic()-started,original_gzip_reopens=0))
        raise


if __name__=='__main__':
    main()
