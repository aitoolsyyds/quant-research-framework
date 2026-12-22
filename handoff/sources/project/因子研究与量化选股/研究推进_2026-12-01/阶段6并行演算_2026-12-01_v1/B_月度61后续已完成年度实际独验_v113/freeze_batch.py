"""Freeze B113 from the original serial comparator's terminal output and receipts."""
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

HOME=Path(__file__).resolve().parent
PREVIOUS=HOME.parent/'B_月度61桶01与02首年实际独验_v109'
PIN='23803b0b5441f4ddf2c247a1016cf508bf08afed50301a85c04d7483feb70cbc'

def sha(raw):
    return sha256(raw).hexdigest()

def main():
    index,adapter=map(Path,sys.argv[1:3])
    initial,terminal=sys.argv[3:5]
    pty,rc=map(int,sys.argv[5:7])
    cmp_cmd=Path(sys.argv[7])
    assert cmp_cmd==adapter/'compare.py'
    idx=index.read_bytes()
    approved=json.loads(idx)
    started={}
    done={}
    wrapper=None
    log=(HOME/'native_batch.log').read_text(encoding='utf-8').splitlines()
    for line in log:
        if not line.startswith('{'):
            continue
        event=json.loads(line)
        if 'wrapper_pid' in event:
            assert wrapper is None and event['requested']==len(approved['readsets'])==6 and event['parallel']==1
            wrapper=event['wrapper_pid']
        elif 'output' in event:
            key=(event['bucket'],event['year'])
            assert key not in started and key not in done
            started[key]=event
        elif 'exit' in event:
            key=(event['bucket'],event['year'])
            assert key in started and key not in done and event['pid']==started[key]['pid']
            done[key]=event
    assert len(started)==len(done)==6 and wrapper
    jobs=[]
    for r in approved['readsets']:
        path=Path(r['path'])
        raw=path.read_bytes()
        assert len(raw)==r['bytes'] and sha(raw)==r['sha256']
        p=json.loads(raw)
        item,=p['years']
        key=(item['bucket'],item['year'])
        st,ed=started[key],done[key]
        assert ed['pid']==st['pid']
        out=Path(st['output'])
        assert out==adapter/f'run_{key[0]:02}_{key[1]}_{r["sha256"][:12]}'
        jobs.append(dict(bucket=key[0],year=key[1],pid=st['pid'],out=str(out),
                     command=[sys.executable,'-B',str(cmp_cmd),'--compare',str(path),r['sha256']],
                     log=str(HOME/'native_batch.log'),readset_sha256=r['sha256'],exit_code=ed['exit']))
    assert rc==int(any(x['exit_code']!=0 for x in jobs))
    with (HOME/'native_terminal.json').open('x',encoding='utf-8') as f:
        json.dump(dict(wrapper_pid=wrapper,exit_code=rc,parallel=1,index_sha256=sha(idx),
             pty=pty,first_chunk=initial,last_chunk=terminal,runs=jobs),f,ensure_ascii=False,indent=2)
        f.write('\n')
    m=(PREVIOUS/'delivery_manifest.json').read_bytes()
    assert sha(m)==PIN
    source=PREVIOUS/'freeze_results.py'
    entry,=[r for r in json.loads(m)['files'] if r['path']==str(source)]
    raw=source.read_bytes()
    assert sha(raw)==entry['sha256'] and len(raw)==entry['bytes']
    old="preflight_notice='Root outer index omits B108 batch status. Original hash and each approved single-year readset were verified before running the unchanged --compare lane sequentially. No numerical body opened in preflight.'"
    new="preflight_notice='Exact signed B113 outer index and the final six single-year pins verified. The prior eight-entry expectation stopped in metadata preflight with zero body opens. The unchanged B108 --batch lane ran one job at a time. Preflight opened no numerical body.'"
    text=raw.decode()
    assert text.count(old)==text.count('FROZEN_B109_REAL_COMPARISON')==1
    text=text.replace(old,new).replace('FROZEN_B109_REAL_COMPARISON','FROZEN_B113_REAL_COMPARISON')
    expected=json.loads((HOME/'preflight_scope.json').read_bytes())
    assert expected['index']['sha256']==sha(idx) and expected['samples']==8784
    assert {(b,y) for b,y,_,_ in expected['jobs']}==set(started)
    needle="assert rc==0 and total==root['keys'] and ns==root['samples']"
    replacement=f"assert rc==0 and total=={expected['total']} and ns=={expected['samples']}"
    assert text.count(needle)==1
    text=text.replace(needle,replacement)
    helper=ModuleType('_b113_reused_audit')
    helper.__file__=str(source)
    exec(compile(text,str(source),'exec'),vars(helper))
    sys.argv=[str(source),str(index),str(HOME),str(adapter),initial,terminal,str(pty),str(rc)]
    helper.main()

if __name__=='__main__':
    main()

