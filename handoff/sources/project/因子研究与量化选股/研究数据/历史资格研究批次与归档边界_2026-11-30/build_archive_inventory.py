"""Content deduplication from accepted manifests; never rehash F1 or copy/upload data."""
import csv,hashlib,json
from collections import Counter,defaultdict
from pathlib import Path
ROOT=Path(__file__).resolve().parent
DATA=ROOT.parent
F1=DATA/'纳斯达克免费数据获取_2026-11-30'
F2=DATA/'历史纳斯达克资格与价格分段_2026-11-30'
SNAP=F1/'snapshots/final_20261130T115334Z'
BOARD=DATA.parent

def main():
    paths={};fail=[]
    def add(p,n,h,dataset,kind,url='',license_status='UNKNOWN_ADDITIONAL_REUSE_RIGHTS'):
        p=Path(p).resolve();k=str(p)
        if not p.is_file() or p.stat().st_size!=n:
            fail.append(dict(path=k,expected_bytes=n,status='MISSING_OR_SIZE_CHANGED'));return
        if k in paths:
            assert paths[k]['bytes']==n and paths[k]['sha256']==h,('conflicting manifests',p)
            paths[k]['datasets'].add(dataset);paths[k]['kinds'].add(kind)
            if url:paths[k]['urls'].add(url)
            return
        paths[k]=dict(path=k,bytes=n,sha256=h,datasets={dataset},kinds={kind},urls={url} if url else set(),
                      license_status=license_status,hash_basis='INHERITED_ACCEPTED_MANIFEST_NO_F1_REHASH')
    j=json.loads((SNAP/'manifest.json').read_text())
    for r in j['source_records']:add(r['path'],r['bytes'],r['sha256'],'F1','original',r.get('url',''),r.get('license_status','UNKNOWN'))
    for key in ['derived_artifacts','reused_artifacts']:
        for r in j[key]:add(r['path'],r['bytes'],r['sha256'],'F1',key)
    index=json.loads((SNAP/'snapshot_index.json').read_text())
    for r in index['files']:add(SNAP/r['path'],r['bytes'],r['sha256'],'F1_FIXED','frozen_metadata_or_derived')
    f2=json.loads((F2/'fixed_delivery_v1_manifest.json').read_text())
    for r in f2['artifacts']:add(r['path'],r['bytes'],r['sha256'],'F2','original' if r['relative_path'].startswith('raw/') else 'metadata_or_derived')
    for r in f2['source_bindings']:add(r['path'],r['bytes'],r['sha256'],'F2_REUSE','reused_binding',r.get('url',''),r.get('license_scope','UNKNOWN'))
    for r in map(json.loads,(ROOT/'requests.jsonl').read_text().splitlines()):
        if r['status']=='downloaded':add(r['path'],r['bytes'],r['sha256'],'F3','original',r['url'],'SEC public information copying policy;issuer/third-party contents not blanket public domain')
    # OSAP original and prepared-upload trees share content. Include both as aliases.
    for name in ['数据备份/OSAP_2026.10','数据备份/上传/OSAP — 美股月度因子分析指标，1926—2025']:
        base=BOARD/name;osap=json.loads((base/'manifest.json').read_text())
        for r in osap['files']:
            status='OSAP_CC_BY_4_0_ATTRIBUTION' if r['path'].startswith('公开数据/') else 'OSAP_CODE_GPL2_OR_COMPANION_DOC_LICENSE_RETAIN_NOTICES'
            add(base/r['path'],r['bytes'],r['sha256'],'OSAP2026.10','reference_dataset_or_code',r.get('source_url',''),status)
        for leaf in ['manifest.json','SHA256SUMS.txt']:
            p=base/leaf
            if p.exists():add(p,p.stat().st_size,hashlib.sha256(p.read_bytes()).hexdigest(),'OSAP2026.10','source_manifest','', 'LOCAL_PROVENANCE_METADATA')
    p=BOARD/'数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/LICENSE'
    add(p,p.stat().st_size,hashlib.sha256(p.read_bytes()).hexdigest(),'OSAP2026.10','source_license','','GPL2_LICENSE_NOTICE_RETAIN')
    # Small manifest entrypoints absent from their own manifests can be hashed here;
    # no F1 raw bytes are read. These metadata hashes are distinguished explicitly.
    for p in [SNAP/'snapshot_index.json',F2/'fixed_delivery_v1_manifest.json',F2/'fixed_delivery_v1_receipt.json']:
        if str(p.resolve()) not in paths:
            add(p,p.stat().st_size,hashlib.sha256(p.read_bytes()).hexdigest(),'MANIFEST_ENTRYPOINT','metadata')
            paths[str(p.resolve())]['hash_basis']='SMALL_MANIFEST_ENTRYPOINT_HASHED_THIS_BATCH'
    groups=defaultdict(list)
    for r in paths.values():groups[(r['sha256'],r['bytes'])].append(r)
    objects=[];aliases=[]
    for (h,n),rs in sorted(groups.items()):
        # Prefer immutable accepted metadata when available; never delete other aliases.
        rs.sort(key=lambda r:('snapshots/final_' not in r['path'],r['path']))
        chosen=rs[0];urls={u for r in rs for u in r['urls']};tags={r['license_status'] for r in rs}
        if any('kibot' in u.lower() for u in urls):family='KIBOT_INTERNAL_ARCHIVE'
        elif any('OSAP2026.10' in r['datasets'] for r in rs):family='OSAP_CC_BY_DATA_GPL_CODE'
        elif any('sec.gov' in u for u in urls) or any('/raw/fsds/' in r['path'] or r['path'].endswith(('/submissions.zip','/companyfacts.zip')) for r in rs):family='SEC_PUBLIC_INFORMATION_WITH_ATTRIBUTION'
        elif any('fred.stlouisfed.org' in u for u in urls):family='FRED_H15_REFERENCE'
        elif any('dartmouth.edu' in u for u in urls):family='FRENCH_FREE_RESEARCH_REFERENCE'
        elif any('nasdaq' in u for u in urls):family='NASDAQ_PUBLIC_ACCESS_ADDITIONAL_RIGHTS_UNKNOWN'
        else:family='LOCAL_METADATA_OR_OTHER_REUSED_SOURCE_RIGHTS_AS_RECORDED'
        object_path='objects/'+h[:2]+'/'+h+'/'+Path(chosen['path']).name
        objects.append(dict(sha256=h,bytes=n,canonical_local_path=chosen['path'],proposed_archive_path=object_path,
                            alias_count=len(rs),license_family=family,
                            license_evidence_json=json.dumps(sorted(tags),ensure_ascii=False),
                            source_urls_json=json.dumps(sorted(urls),ensure_ascii=False),
                            datasets=';'.join(sorted({d for r in rs for d in r['datasets']})),
                            hash_basis='Accepted manifests;no new F1 content rehash;size/existence checked now'))
        for r in rs:aliases.append(dict(local_path=r['path'],sha256=h,bytes=n,proposed_archive_path=object_path,datasets=';'.join(sorted(r['datasets'])),kinds=';'.join(sorted(r['kinds'])),hash_basis=r['hash_basis']))
    for name,rows in [('archive_unique_objects.csv',objects),('archive_path_aliases.csv',aliases)]:
        with (ROOT/'derived'/name).open('w',newline='') as f:
            w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    families={}
    for family in sorted({r['license_family'] for r in objects}):
        rs=[r for r in objects if r['license_family']==family];families[family]=dict(unique_objects=len(rs),bytes=sum(r['bytes'] for r in rs))
    summary=dict(scope='Accepted F1 originals/derived/frozen metadata and listed reuse,F2 artifacts/references,OSAP67-file original+upload aliases,F3 successful originals. Earlier unaccepted probes,unlisted extracted OSAP source trees,temporary/partial/cache files excluded.',
      unique_local_paths=len(paths),path_bytes=sum(r['bytes'] for r in paths.values()),
      unique_content_objects=len(objects),deduplicated_bytes=sum(r['bytes'] for r in objects),
      duplicate_content_alias_paths=len(paths)-len(objects),
      avoided_duplicate_bytes=sum(r['bytes'] for r in paths.values())-sum(r['bytes'] for r in objects),
      existence_and_size_failures=fail,groups=families,
      source_truth='SHA from accepted manifests;not a new full-file integrity attestation;archive owner should verify upload hashes and ACL.',
      upload_performed=False,target_account='contact.invalid')
    (ROOT/'derived/archive_inventory_summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    assert not fail,fail
    print(json.dumps(summary,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
