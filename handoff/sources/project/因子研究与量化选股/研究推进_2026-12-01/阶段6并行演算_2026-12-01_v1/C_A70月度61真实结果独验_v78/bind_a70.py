"""Resolve only the frozen A70 control manifest and exact member metadata."""
from hashlib import sha256
import json
from pathlib import Path

H=Path(__file__).resolve().parent
N=H.parent
A70=N/'A_月度61真实校准_v70'
ROOT=N/'A_MONTH61共享计算与恢复_v69/real_calibration_v70'
MAN='fbe5f51feb5e3ef27d2eaf78e91d497133f82e55ff13aed55cad307f8c0bcd95'
IDENT='51b73acaa54b6f4ffdc9707938aa0f1fb56b42c8b3a664fe47307fe8526f4b41'
A69='74ddbbdea59d518a5811c78da61ea472ea1bda4d9a98cb32b7804fea864d73c9'
C76='1a9aff261469a4fadb21a90a16396fc043029d0a145c3e9b02d82965a19a5e2c'


def create():
    manifest=A70/'delivery_manifest.json'
    raw=manifest.read_bytes()
    assert sha256(raw).hexdigest()==MAN
    doc=json.loads(raw)
    assert doc['file_count']==len(doc['files'])==132 and doc['run_id']==IDENT and doc['a69_frozen']['sha256']==A69
    pins={Path(r['path']):r for r in doc['files']}
    assert len(pins)==132

    def select(path,relative_to):
        r=pins[path]
        assert path.resolve()==path and path.stat().st_size==r['bytes']
        return dict(path=str(path),relative_path=str(path.relative_to(relative_to)),bytes=r['bytes'],sha256=r['sha256'])

    files={}
    for s,folder in (('resumed','shards'),('baseline','baseline')):
        files[s]={year:{n:select(ROOT/folder/year/n,ROOT) for n in ('commit.json','features.jsonl.gz')}
                  for year in ('2010','2019','2020','2024','2025')}
    size=sum(fs['features.jsonl.gz']['bytes'] for pairs in files.values() for fs in pairs.values())
    assert size==173277628
    release=doc['release']
    assert Path(release['path']).name=='A70月度61真实校准16287键放行_v1.json'
    b=Path(release['path']).read_bytes()
    assert sha256(b).hexdigest()==release['sha256']
    config=json.loads(b)
    assert config['independent_expectations_sha256']==C76 and config['expected_keys']==16287
    return dict(status='CONTROLLER_BOUND_FINISHED_A70_COMPARISON',a69_code_manifest_sha256=A69,c76_ready_sha256=C76,
        expected_keys=16287,candidate_root=str(ROOT),candidate_final_manifest=dict(path=str(manifest),bytes=len(raw),sha256=MAN),
        calculation_run_id=IDENT,lanes=files,receipts={name:select(ROOT/(name+'_receipt.json'),ROOT)
            for name in ('prefix','resume','baseline')},idempotent_native={name:select(A70/name,A70)
            for name in ('idempotent_native.log','idempotent_native.exit','native_sessions.json')},
        adopted_release=release,expected_and_locator_body_bytes=27303919,candidate_body_bytes=size,
        combined_compressed_bytes=size+27303919,raw_source_reads=0,comparison_body_cap=256<<20)


if __name__=='__main__':
    with (H/'binding.json').open('x') as f:json.dump(create(),f,ensure_ascii=False,indent=2,sort_keys=True);f.write('\n')
    print(sha256((H/'binding.json').read_bytes()).hexdigest())
