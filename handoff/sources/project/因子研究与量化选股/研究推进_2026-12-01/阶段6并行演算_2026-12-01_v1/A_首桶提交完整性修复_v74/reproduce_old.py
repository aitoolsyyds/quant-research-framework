"""Run only the frozen old verifier on B66's public artificial counterexamples."""
import ast
from hashlib import sha256
import json
from pathlib import Path
import os

H=Path(__file__).resolve().parent
P=H.parent
A=P/'A_首完整桶年共享输入与薄接入_v73'
B=P/'B_A73薄运行器独立验收_v66'


def main():
    path=A/'thinrunner.py'; body=path.read_bytes()
    assert sha256(body).hexdigest()=='0c250d4cde0fb663a692639a9f7a41261e242a9c6a7cd3290cea1ab121232eea'
    target=next(n for n in ast.parse(body).body if getattr(n,'name','')=='verify_commit')
    def need(b,reason):
        if not b: raise ValueError(reason)
    e=dict(json=json,Path=Path,need=need,sha=lambda x:sha256(x).hexdigest())
    exec(compile(ast.Module(body=[target],type_ignores=[]),str(path),'exec'),e)
    finding=(B/'qa_result.json').read_bytes()
    cases=json.loads(finding)['findings']
    reports=[]
    for item in cases:
        p=Path(item['mutated_own_only'])
        assert p.is_relative_to(B/'negative_commits') and p.name=='commit.json'
        bb=p.read_bytes()
        c=json.loads(bb)
        assert c['keys']==366
        expected=dict(keys=c['keys'],expected_canonical_key_sha256=c['key_sha256'])
        result=e['verify_commit'](p.parent,c['identity'],expected)
        assert result==c
        out=H/(item['case']+'.old_counterexample.json')
        with out.open('xb') as f: f.write(bb)
        reports.append(dict(case=item['case'],observed='OLD_ACCEPTED_AS_COMMITTED',expected='REJECT',
                            original_fixture_file=str(p),sha256=sha256(bb).hexdigest(),preserved_copy=out.name))
    assert len(reports)==4
    result=dict(status='OLD_B66_PUBLIC_FAILURE_REPRODUCED',pid=os.getpid(),cases=reports,
                B66_report_sha256=sha256(finding).hexdigest(),original_quote_or_real_cache_opened=0)
    with (H/'old_reproduction.json').open('x') as f: json.dump(result,f,ensure_ascii=False,indent=2)
    print(json.dumps(dict(pid=os.getpid(),old_bad_acceptances=4,expected_new_acceptances=0)))


if __name__=='__main__':
    main()
