"""Prepare D111 controller-copy bytes and run control-only checks. Never execute real mode."""
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import sys

HERE=Path(__file__).resolve().parent
D111=HERE.parent/'D_财报162前两月统一批次准备_v111'
CTL=HERE.parents[2]/'中控'/'新中控接手_2026-12-01'
C117=HERE.parent/'C_财报162逐年独立预期入口_v116'/'real_first_two_months_v1'
CG='C117财报首两月真实事前独立预期中控限定验收_v1.json'
FINAL=CTL/'D111财报201002与201003两月完整池实际计算放行_v1.json'
READY_SHA='356b68a40f4cdab91070c0277bf9892b4bddddc09ea20feb6e56dfb42f057739'
CODE_SHA='bc4c48df5ceb419b58332b3cc6e7bfe031925c2b817b58e2512aac885ae5bec7'
PLAN_SHA='a81af1ff83f6c4dd23122a6801db0fe247a4132d437f9bd7e6f664709343920a'


def wire(obj):
    return (json.dumps(obj,ensure_ascii=False,indent=2)+'\n').encode()


def pin(p, sha=None):
    raw=p.read_bytes()
    d=dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    assert sha is None or d['sha256']==sha,p
    return d,raw


def output(path, data):
    with path.open('xb') as f:
        f.write(data)


def main():
    code,raw=pin(D111/'CODE_READY.json',CODE_SHA)
    meta=json.loads(raw)
    plan,raw=pin(D111/'production_plan.json',PLAN_SHA)
    config=json.loads(raw)
    assert meta['plan']==plan and not meta['real_execution_released']
    forbidden={x['path'] for x in config['prepared']}
    audit_attempts=[]
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path=Path(os.fsdecode(args[0])).absolute()
        if str(path) in forbidden or (path.is_relative_to(C117) and path!=C117/'READY.json'):
            audit_attempts.append(str(path))
            raise ValueError('D114_CONTROL_ONLY')
    sys.addaudithook(audit)

    pins,raw=pin(Path(meta['manifest']['path']),meta['manifest']['sha256'])
    assert pins==meta['manifest']
    members=json.loads(raw)['members']
    for p in members.values():
        assert pin(Path(p['path']),p['sha256'])[0]==p
    assert len(members)==46
    sys.path.insert(0,str(D111))
    import batch
    old,rt,plans,inputs=batch.setup(('201002','201003'))
    rebuilt= batch.plan_summary(old,rt,plans,inputs)
    assert rebuilt==config and old.CTL==CTL
    assert len(forbidden)==709 and sum(x['bytes'] for x in config['prepared'])==350760923
    assert all(Path(x['path']).stat().st_size==x['bytes'] for x in config['prepared'])

    src,raw=pin(C117/'READY.json',READY_SHA)
    ready=json.loads(raw)
    assert src['bytes']==10383 and ready['effects'] is False
    assert ready['status']=='C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY'
    assert set(ready['months'])=={'201002','201003'}
    observed={}
    for m,p in plans.items():
        item=ready['months'][m]
        digest=batch.sample_digest(rt,p)
        assert (item['keys'],item['source_count'],item['native_count'],item['decision_at'],item['expected_key_sha256'])==(
                2916,162,18,p['decision_at'],digest)
        assert p['expected_keys']==config['months'][m]['total_keys']
        assert sum(item['states'].values())==2916
        observed[m]=item['states']
    assert observed=={
        '201002':{'FINITE':2184,'HELD':539,'SOURCE_NULL':193},
        '201003':{'FINITE':2211,'HELD':539,'SOURCE_NULL':166}}
    acceptance,raw=pin(CTL/CG)
    accepted=json.loads(raw)
    assert accepted['status']=='ACCEPTED_PRESPECIFIED_REAL_INDEPENDENT_EXPECTATIONS_ONLY'
    assert accepted['keys']==5832 and accepted['effects'] is False
    out=D111/'real_201002_201003_v1'
    assert not out.exists() and out.resolve()==out and not FINAL.exists()
    assert src['bytes']<65536 and Path(src['path']).parts[-3].startswith('C_')
    free=shutil.disk_usage(D111).free
    required=old.CAPS['disk_reserve_bytes']+old.CAPS['output_bytes']
    assert free>=required and config['caps']==old.CAPS and not audit_attempts

    candidate=dict(status='ROOT_RELEASED_D111_EXACT_TWO_MONTH_CORRECTNESS_ONLY',
         periods=['201002','201003'],keys=836568,code_ready=code,plan=plan,caps=old.CAPS,out=str(out),
         independent_ready={m:src for m in plans},prepared_passes=1,prior=None,effects=False)
    draft=HERE/'D111待中控签发_release.draft.json'
    output(draft,wire(candidate))
    draft_pin=pin(draft)[0]
    p=Path(sys.executable)
    assert p.is_absolute() and p.name=='python'
    args=[str(p),'-B',str(D111/'batch.py'),'real','--period','201002','--period','201003','--release',
          str(FINAL),'--release-sha256',draft_pin['sha256'],'--out',str(out)]
    cli=shlex.join(args)
    output(HERE/'absolute_cli.txt',(cli+'\n').encode())
    out_obj=dict(status='DRAFT_BYTES_ONLY_NO_RELEASE_ISSUED',draft=draft_pin,intended_controller_path=str(FINAL),
          real_out=str(out),argv=args,command=cli,plan=plan,code_ready=code,public_manifest=pins,
          public_members_readback=len(members),independent_accepted_metadata=acceptance,independent_ready=src,
          monthly_independent_states=observed,prepared_pins_stat_only=len(forbidden),prepared_body_opens=0,
          independent_answer_body_opens=0,free_bytes=free,disk_required_bytes=required,
          producer_not_started=True,release_file_written_to_controller=False,open_attempts=audit_attempts,
          notes='Expected production status is present only in inactive draft bytes outside the controller directory.')
    output(HERE/'preflight.json',wire(out_obj))
    print('D114_DRAFT',draft_pin['bytes'],draft_pin['sha256'],len(forbidden),free)
    print(cli)


if __name__=='__main__':
    main()
