"""D80 validate public pins and stat prepared inputs. No prepared body opens."""
from hashlib import sha256
import argparse
import json
import shutil
from pathlib import Path

H=Path(__file__).resolve().parent
D79=H.parent/'D_历史69节点真实供给接入_v79'
READY=D79/'prepared_provider_v1'
TARGET=H.parent.parents[1]/'中控/新中控接手_2026-12-01'/'D80历史69节点prepared供给实际接入放行_v1.json'


def pin(p,expected=None):
    x=p.read_bytes()
    a=dict(path=str(p),bytes=len(x),sha256=sha256(x).hexdigest())
    if expected is not None:
        assert a==expected,p
    return x,a


def main():
    cli=argparse.ArgumentParser()
    cli.add_argument('--out',type=Path,required=True)
    args=cli.parse_args()
    assert args.out.resolve().parent==H and not args.out.exists()
    m,mp=pin(D79/'delivery_manifest.json')
    assert mp['sha256']=='be3dded5ccbb8cc057b48f7ec3f85e2d1b1d9be3fad1b171182f359e5b893c04'
    docs=json.loads(m)['members']
    assert len(docs)==11
    for p in docs.values(): pin(Path(p['path']),p)
    pp=docs['provider_plan.json']
    p=json.loads(pin(Path(pp['path']),pp)[0])
    assert pp['sha256']=='a6ee024b3301a4d99392d41a1ff653762b8d23e0409a0a1784f6575f52d528ca'
    assert not READY.exists() and not READY.is_symlink()
    related=[p['roster'],*p['references'],*(x for r in p['ordered_tape_parts'].values() for x in r['tapes'].values())]
    assert len(related)==len({r['path'] for r in related})==535 and len(p['nodes'])==69
    assert sum(x['bytes'] for x in related)==39140529
    for r in related:
        b=Path(r['path']); st=b.stat()
        assert b.resolve()==b and st.st_size==r['bytes'],b
        if 'stat' in r: assert r['stat']==[st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns],b
        if 'mtime_ns' in r: assert r['mtime_ns']==st.st_mtime_ns,b
    free=shutil.disk_usage(H).free
    assert free>=p['caps']['disk_reserve_bytes']+p['caps']['output_bytes']
    status='WAIT_EXACT_D80_CONTROLLER_RECEIPT'
    release=None
    if TARGET.is_file():
        assert TARGET.resolve()==TARGET and 0<TARGET.stat().st_size<=65536
        raw,release=pin(TARGET)
        x=json.loads(raw)
        assert x['status']=='D79_EXACT_PREPARED_HISTORY_PROVIDER_INPUTS_RELEASED'
        assert x['delivery_manifest_sha256']==mp['sha256'] and x['provider_plan_sha256']==pp['sha256']
        assert (x['caps'],x['node_count'],x['prepared_read_count'],x['source_body_or_footer_bytes'],x['effect_authorized'])==(
          p['caps'],69,535,0,False)
        status='D80_READY_TO_START_EXACT_INPUT_SCOPE'
    result=dict(status=status,D79_manifest=mp,provider_plan=pp,release=release,
        release_expected_path=str(TARGET),declared_run_output=str(READY),caps=p['caps'],
        checked_prepared_stats=len(related),free_bytes=free,original_or_prepared_body_reads=0,launched_native_processes=0)
    with args.out.open('x') as f:
        json.dump(result,f,ensure_ascii=False,indent=2)
        f.write('\n')
    print(status,release and release['sha256'],flush=True)


if __name__=='__main__':
    main()
