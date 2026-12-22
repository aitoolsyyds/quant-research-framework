"""Read back D65's changes, tests and input lineage without opening qualification data."""
import difflib
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
D63 = ROOT / 'D_四锚点参考节点与资格供给_v63'
D64 = ROOT / 'D_四锚点完整参考资格名册_v64'
C81 = ROOT / 'C_D63资格节点接口独验_v81'
CTL = ROOT.parents[1] / '中控/新中控接手_2026-12-01'
EXPECTED = {
    D63/'delivery_manifest.json': '2e69afd8e3ddb33db3174e232ebb19d255e23cbad3e716dcc5579b68273a7e8a',
    D64/'delivery_manifest.json': '8f056da7eb6c9e79599dca7adc21b9b1e1a52861471b068b0e94adcb03eaa895',
    HERE/'inflate_receipt.json': '9cc101504a7621dd4d62a7b77b81562b758fa3744694e020f00f40095914bb52',
}
NAMES = ('qualification.py','materialize.py','test_artificial.py','node_plan.py')


def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def load(path):
    return json.loads(path.read_bytes())


def save(name, value):
    with (HERE/name).open('x') as out:
        json.dump(value,out,indent=2,ensure_ascii=False)
        out.write('\n')


def main():
    before = {str(p):pin(p) for p in EXPECTED}
    assert all(before[str(p)]['sha256']==digest for p,digest in EXPECTED.items())
    frozen = load(D63/'delivery_manifest.json')['members']
    assert all(pin(D63/name)==expected for name,expected in frozen.items())
    old_attempt = load(D64/'delivery_manifest.json')['members']
    assert all({k:v for k,v in pin(Path(name)).items() if k!='path'}==expected
               for name,expected in old_attempt.items())
    controller=CTL/'D65解压计数边界中控独立核验_v1.json'
    c81=load(C81/'result.json')
    artificial=load(HERE/'artificial_run/test_result.json')
    assert artificial['original_behavior_checks']==21 and artificial['new_regression_checks']==17
    assert {x['check'] for x in c81['findings']} <= set(artificial['checks'])
    assert artificial['qualification_payload_reads']==artificial['formula_calls']==artificial['labels']==0
    assert artificial['rss_bytes']<1<<30 and artificial['pyarrow_cpu_threads']==artificial['pyarrow_io_threads']==2
    inflated=load(HERE/'inflate_receipt.json')
    assert inflated['inflated_exact_bytes']==37947763 and inflated['gzip_members_verified']==1
    assert inflated['cumulative_prepared_source_bytes']==3195838
    changes=[]
    for name in NAMES:
        changes.extend(difflib.unified_diff((D63/name).read_text().splitlines(keepends=True),
            (HERE/name).read_text().splitlines(keepends=True),fromfile='D63/'+name,tofile='D65/'+name))
    (HERE/'D63_to_D65.diff').write_text(''.join(changes))
    save('candidate_protocol.json',dict(status='CODE_AND_ARTIFICIAL_ONLY_PENDING_INDEPENDENT_QA_AND_REAL_RELEASE',
        prior_and_count_pins=before,c81_issues=pin(C81/'result.json'),controller_inflate_review=pin(controller),
        frozen_D63_members_verified=len(frozen),frozen_D64_members_verified=len(old_attempt),
        roster_scope=dict(dates=109,nodes=450,full_candidate_axis=21052,output_anchors=4),actual_roster_calls=0,
        prospective_caps=dict(inflate=64*(1<<20),new_prepared_bytes=1657022,
            prospective_cumulative_prepared_bytes=4852860,control=32*(1<<20),source_footer=0,
            rss=1<<30,output=16*(1<<20),disk_reserve=8*(1<<30),threads=2),
        known_prior_prepared_bytes=3195838,
        future_inputs='Exactly D63 files_once, plus local immutable code/control and inflate receipt.',
        actual_time_policy='NULL, trust bound frozen date-state model only.'))
    files={str(p.relative_to(HERE)):pin(p) for p in sorted(HERE.rglob('*')) if p.is_file()}
    assert sum(x['bytes'] for x in files.values())<16*(1<<20)
    save('delivery_manifest.json',dict(status='D65_CODE_READY_PENDING_INDEPENDENT_ACCEPTANCE',
        members=files,runs=dict(inflate=dict(pid=inflated['pid'],exit=0,chunk='f0eaf0'),
        artificial=dict(pid=artificial['PID'],session=94521,exit=0,chunk='fd15bd',checks=38),
        artificial_attempt1=dict(session=3969,exit=1,chunk='bc75cd',
            retained='native_test_attempt1.log')),real_rosters_executed=0))
    manifest=pin(HERE/'delivery_manifest.json')
    save('CODE_READY.json',dict(status='D65_CANDIDATE_AWAIT_INDEPENDENT_QA_NO_REAL_ROSTER_RUN',
                               manifest=manifest,artificial_checks=38))
    assert all(pin(HERE/name)==p for name,p in files.items())
    print(json.dumps(dict(manifest=manifest,members=len(files),bytes=sum(x['bytes'] for x in files.values())),
                     ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
