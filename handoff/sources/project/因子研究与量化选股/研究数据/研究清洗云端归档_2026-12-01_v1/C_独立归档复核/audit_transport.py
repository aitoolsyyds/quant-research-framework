"""Transport metadata + bounded bytes audit. No full production tar/chunk hash replay."""
from pathlib import Path
from collections import Counter
import hashlib,json
HERE=Path(__file__).resolve().parent
T=HERE.parent/'A_有效数据归档/transport_chunks_v1'
load=lambda p:json.loads(Path(p).read_text())
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
manifest_path=T/'transport_manifest.json';manifest_sha=sha(manifest_path);m=load(manifest_path)
previous=load(HERE/'facts_package_review_v1.json')['packages']+load(HERE/'nonfact_package_review_v2.json')['packages'];expected={p['package_id']:p for p in previous}
assert len(expected)==85 and {p['package_id'] for p in m['packages']}==set(expected)
assert len(m['packages'])==85 and m['chunk_limit_bytes']==80*1024**2
objects=[];results=[];sample_bytes=0;source_tar_sha_streams=0
for p in m['packages']:
    old=expected[p['package_id']];tar=Path(p['original_tar_path']);st=tar.stat()
    assert (st.st_size,st.st_mtime_ns)==(old['bytes'],old['mtime_ns'])==(p['original_bytes'],p['original_mtime_ns'])
    assert p['original_sha256']==old['producer_single_stream_sha256']
    assert sha(p['original_receipt_path'])==p['original_receipt_sha256']==old['receipt_sha256']
    if p['transport_kind']=='DIRECT_EXISTING_TAR_NO_COPY':
        assert len(p['objects'])==1 and p['original_bytes']<=m['chunk_limit_bytes']
        obj=p['objects'][0];assert Path(obj['path'])==tar and obj['bytes']==p['original_bytes'] and obj['sha256']==p['original_sha256']
        objects.append(obj);chunks=0
    else:
        assert p['transport_kind']=='CONTIGUOUS_TAR_BYTE_CHUNKS' and p['original_bytes']>m['chunk_limit_bytes']
        r=load(p['chunk_receipt_path']);assert r['package_id']==p['package_id'] and r['original_sha256']==p['original_sha256'] and r['original_bytes']==p['original_bytes'] and r['chunks']==p['chunks']
        assert r['source_tar_passes_this_success']==1 and r['source_tar_sha_verified'] and r['source_stat_before_after']
        assert p['original_sha_verified_in_split'];source_tar_sha_streams+=1
        offset=0
        with tar.open('rb') as original:
            for i,c in enumerate(p['chunks'],1):
                path=Path(c['path']);before=path.stat();assert path.parent==T/'chunks'
                assert c['index']==i and c['offset']==offset and c['name']==path.name and 0<c['bytes']<=m['chunk_limit_bytes']
                assert (before.st_size,before.st_mtime_ns)==(c['bytes'],c['mtime_ns'])
                assert len(c['sha256'])==64 and all(x in '0123456789abcdef' for x in c['sha256'])
                # Verify every chunk's first and last 64 bytes against its declared
                # original-tar offset. This is a bounded sample, not a full SHA proof.
                positions=sorted({0,max(0,c['bytes']-64)})
                with path.open('rb') as fragment:
                    for pos in positions:
                        n=min(64,c['bytes']-pos);fragment.seek(pos);original.seek(offset+pos)
                        actual=fragment.read(n);ref=original.read(n);assert actual==ref
                        sample_bytes+=len(actual)+len(ref)
                after=path.stat();assert (after.st_size,after.st_mtime_ns)==(before.st_size,before.st_mtime_ns)
                offset+=c['bytes'];objects.append(c)
        assert offset==p['original_bytes'];chunks=len(p['chunks'])
    after=tar.stat();assert (after.st_size,after.st_mtime_ns)==(st.st_size,st.st_mtime_ns)
    results.append({'package_id':p['package_id'],'original_tar_sha256':p['original_sha256'],'original_bytes':p['original_bytes'],'transport_kind':p['transport_kind'],'chunks':chunks,'status':'PASS_METADATA_STAT_OFFSET_SAMPLES'})
assert len(objects)==m['transport_object_count']==313 and len({o['path']for o in objects})==len(objects)
assert sum(o['bytes']for o in objects)==sum(p['original_bytes']for p in m['packages'])==22869657600
assert sha(manifest_path)==manifest_sha
r={'status':'PASS_TRANSPORT313_METADATA_STREAM_RECEIPTS_AND_BOUNDED_SAMPLES','manifest_sha256':manifest_sha,'packages':results,'original_tars':85,'original_identity_preserved':True,'split_packages':source_tar_sha_streams,'chunk_files':sum(p['chunks']for p in results),'direct_packages':sum(p['transport_kind']=='DIRECT_EXISTING_TAR_NO_COPY'for p in results),'transport_objects':len(objects),'max_object_bytes':max(o['bytes']for o in objects),'total_bytes':sum(o['bytes']for o in objects),'independent_sample_bytes_read_including_original':sample_bytes,'full_GB_rehash_by_C':False,'independent_all_chunk_hashes_recomputed':False,'wholeSHA_evidence':'A50largeorig tar single splitstreams verify originalSHA+278pieceSHAs; Cmatches original85acceptedreceipts, chunkreceipts, sizes/mtime/order/offset and 64bytefirstlast everypiece.','restoration_gate_gap':'restore_transport.py reassembles+checks originaltarSHA; safe_extract does not emit per-memberverifiedextractionreceipt or restore exactnsmtime. Dstill requires an externalverifiedextractor; do not substitute manually asserted flags.','cloud_acceptance':False,'factor_label_effects':0}
(HERE/'transport_independent_review_v1.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:v for k,v in r.items()if k!='packages'},ensure_ascii=False,indent=2))
