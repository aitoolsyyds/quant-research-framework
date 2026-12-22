"""Prepare new completed-year metadata after this approved batch. This does not release reads."""
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import os
import sys

def main():
    parent,adapter,current=map(Path,sys.argv[1:])
    forbidden=[]
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0]))
        if p.suffix in ('.parquet','.gz','.zip','.npz','.arrow') or p.name=='commit.json':
            forbidden.append(str(p))
            raise ValueError('YEAR_METADATA_ONLY:'+str(p))
    sys.addaudithook(audit)
    code=adapter/'compare.py'
    manifest=json.loads((adapter/'delivery_manifest.json').read_bytes())
    pin=next(x for x in manifest['files'] if x['path']==str(code))
    b=code.read_bytes()
    assert (len(b),sha256(b).hexdigest())==(pin['bytes'],pin['sha256'])
    m=importlib.util.module_from_spec(importlib.util.spec_from_file_location('_b109_frozen_b108_metadata',code))
    exec(compile(b,str(code),'exec'),m.__dict__)
    cur=json.loads(current.read_bytes())
    previous=set()
    for r0 in cur['readsets']:
        js=Path(r0['path']).read_bytes()
        assert len(js)==r0['bytes'] and sha256(js).hexdigest()==r0['sha256']
        x=json.loads(js); yy,=x['years']
        previous.add((yy['bucket'],yy['year']))
    rr=json.loads(Path(cur['readsets'][0]['path']).read_bytes())
    idx=rr['production_release_index']
    pidx=json.loads(m.read(m.ref_path(idx),idx))
    e=m.load_engine()
    _,v0=e.prior_binding().setup()
    _,axis,_=v0.load_b72()
    control=axis.Control()
    archive=m.NUM/'A_MONTH61桶01与02实际执行包装准备_v102/runs/a103_b01_b02_2010_2025'
    draft=[]
    for y in range(2019,2026):
        for b in (1,2):
            if (b,y) in previous:
                continue
            label=f'{b:02}_{y}'
            ready_path=archive/f'job_{label}'/'RESULT_READY.json'
            if not ready_path.is_file():
                continue
            ready=m.pin(ready_path)
            r=control.json(ready_path,ready)
            manifest=control.json(m.ref_path(r['manifest']),r['manifest'])
            product=control.json(m.ref_path(r['result']),r['result'])
            expected=pidx['bucket_independent_expected_ready'][str(b)]
            ctx=m.freeze_inputs(control,idx,b,y,expected['sha256'])
            item=dict(year=y,bucket=b,job_id=label,result_ready=ready,manifest=r['manifest'],production_result=r['result'])
            data,x,log=m.native_refs(r,manifest,product,item,ctx['wave'],ctx['annual'])
            native=control.json(m.ref_path(x),x)
            m.check_native(native,data,ctx['job'],ctx['annual']['release_ref'],label)
            _,v=m.engine_for(ctx)
            _,parts,commits,_=v.check_product(data,ctx['annual'],ctx['summary'],y)
            p=dict(status='DRAFT_METADATA_ONLY_NOT_A_READ_AUTHORITY',bucket=b,efficacy=False,
                   production_release_index=idx,independent_expected_ready_sha256=expected['sha256'],years=[item])
            draft.append(dict(readset_draft=p,native_exit=x,native_log=log,pid=native['pid'],
                    plan_summary=ctx['summary'],protected_result_parts=len(parts),protected_commits=len(commits)))
    assert not forbidden
    f=parent/'next_completed_years_control_drafts.json'
    with f.open('x',encoding='utf-8') as out:
        json.dump(dict(status='PUBLIC_METADATA_FOR_CONTROLLER_ADOPTION_ONLY',entries=draft,
                       formal_keys=sum(e['plan_summary']['full_keys'] for e in draft),
                       registered_samples=sum(e['plan_summary']['sample_keys'] for e in draft),
                       data_body_opens=0,paid_source_opens=0,producer_result_parts_opened=0,control_bytes=control.bytes,
                       public_pid=os.getpid(),effects=False),out,ensure_ascii=False,indent=2)
        out.write('\n')
    print(json.dumps(dict(status='COMPLETED_CONTROL_DRAFTS_READY',pin=m.pin(f),
          checks=[(x['readset_draft']['bucket'],x['readset_draft']['years'][0]['year'],x['plan_summary']['full_keys'],
                   x['plan_summary']['sample_keys']) for x in draft],body_opens=0),ensure_ascii=False))

if __name__=='__main__':
    main()

