"""Generate the inspectable A74 launcher from the exact frozen A73 source."""
from pathlib import Path
from frozen_a73 import A73, HERE, ORIGINAL_RUNNER_SHA, checked


def main():
    base=checked(A73/'thinrunner.py',ORIGINAL_RUNNER_SHA).decode()
    code=base
    def replace(old,new):
        nonlocal code
        assert code.count(old)==1,old
        code=code.replace(old,new)
    replace('"""Thin A69 engine caller with native-local data and direct A71/A72 encoding."""',
            '"""A74 launcher derived from A73; only checkpoint and run-identity hooks change."""')
    replace('from prepare_bucket import (A69', '''from frozen_a73 import A73, HERE, INPUT_SHA, THIN_SHA, ORIGINAL_RUNNER_SHA, load_prepare, fixture_pin
from types import ModuleType

VERIFIER_PATH=HERE/'commit_guard.py'
VERIFIER_BYTES=VERIFIER_PATH.read_bytes()
VERIFIER_SHA=sha256(VERIFIER_BYTES).hexdigest()
_VERIFIER=ModuleType('_a74_commit_guard')
_VERIFIER.__file__=str(VERIFIER_PATH)
exec(compile(VERIFIER_BYTES,str(VERIFIER_PATH),'exec'),vars(_VERIFIER))
CommitVerifier,COMMIT_VERSION=_VERIFIER.CommitVerifier,_VERIFIER.VERSION

PREPARE_SHA=load_prepare()
FIXTURE_PIN=fixture_pin()
from prepare_bucket import (A69''')
    replace("PROFILE='A73_C79_BUCKET08_COMPLETE_2010_NEXT_CLOSE_PLUS_ONE_V1'",'''H=HERE
OWNED_OUTPUT_CAP=64*1024*1024
PROFILE='A73_C79_BUCKET08_COMPLETE_2010_NEXT_CLOSE_PLUS_ONE_V1'


def local_room():
    used=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    need(used<OWNED_OUTPUT_CAP,'A74_OWNED_OUTPUT_CAP')
    return OWNED_OUTPUT_CAP-used
''')
    replace("    persist(target,bb)","    need(len(bb)+4096<=local_room(),'A74_OWNED_OUTPUT_CAP')\n    persist(target,bb)")
    replace("    manifest=rx.json(H/'INPUT_DATA_MANIFEST.json',release['input_manifest_sha256'])",
            "    need(release['input_manifest_sha256']==INPUT_SHA,'FROZEN_A73_INPUT_MANIFEST')\n    manifest=rx.json(A73/'INPUT_DATA_MANIFEST.json',INPUT_SHA)")
    replace("         release.get('expected_keys')==36844","         release.get('a74_commit_schema_version')==COMMIT_VERSION and\n         release.get('a74_commit_verifier_sha256')==VERIFIER_SHA and\n         release.get('expected_keys')==36844")
    a=code.index('\ndef verify_commit(')
    b=code.index('\n\ndef concrete_target(',a)
    code=code[:a]+code[b:]
    replace("    codes={n:sha((H/n).read_bytes()) for n in ('thinrunner.py','prepare_bucket.py')}",
            """    codes=dict(a74_launcher=sha((H/'thinrunner.py').read_bytes()),
               a74_commit_version=COMMIT_VERSION,a74_commit_verifier=VERIFIER_SHA,
               a73_prepare=PREPARE_SHA,a73_input_manifest=INPUT_SHA,a73_thin_manifest=THIN_SHA,
               a73_original_thinrunner=ORIGINAL_RUNNER_SHA)""")
    replace("""    if phase=='H2':
        for node in plan['phase_keys']['H1']['microbatches']:
            verify_commit(d0/f'H1_{node["sequence"]:02d}',identity,node)
    schedule=""","""    verifier=CommitVerifier(codec,geo,VERIFIER_SHA,engine.origin,identity,rss)
    allowed={f'{label}_{node["sequence"]:02d}':(label,node)
             for label,s in plan['phase_keys'].items() for node in s['microbatches']}
    existing={}
    for directory in sorted(d0.iterdir()):
        need(directory.is_dir() and directory.name in allowed,'UNKNOWN_CHECKPOINT_IN_COMMITTED_ROOT')
        label,node=allowed[directory.name]
        existing[directory.name]=verifier.verify(directory,label,node)
    if phase=='H2':
        need(all(tag in existing for tag,(label,_) in allowed.items() if label=='H1'),
             'INCOMPLETE_H1_PREFIX')
    schedule=""")
    replace("""            if final.exists():
                old=verify_commit(final,identity,node)""","""            if tag in existing:
                old=existing[tag]""")
    replace("                        row['scope_profile']=PROFILE","                        row['scope_profile']=PROFILE\n                        row['commit_schema_version']=COMMIT_VERSION")
    replace("result_origin=engine.origin,no_intermediate_gzip=True)","result_origin=engine.origin,no_intermediate_gzip=True,**verifier.version_fields())")
    replace("    result=dict(identity=identity,phase=phase,","    local_room()\n    result=dict(identity=identity,phase=phase,checkpoint_owned_read_bytes=verifier.owned_bytes,\n                checkpoint_control_read_bytes=verifier.control_bytes,checkpoint_validation_versions=verifier.version_fields(),")
    replace("        trace,tot=observe_io(rx,d,args.real)",
            "        rx.register({A73/'prepare_bucket.py':PREPARE_SHA})\n        trace,tot=observe_io(rx,d,args.real)")
    replace("                f=H/'fixture.py'","                f=A73/'fixture.py'")
    replace("fixture=module('_a73_fixture',f,f.read_bytes())","fixture=module('_a73_fixture',f,rx.read(f,FIXTURE_PIN))")
    out=HERE/'thinrunner.py'
    compile(code,str(out),'exec')
    with out.open('x') as f:
        f.write(code)


if __name__=='__main__':
    main()
