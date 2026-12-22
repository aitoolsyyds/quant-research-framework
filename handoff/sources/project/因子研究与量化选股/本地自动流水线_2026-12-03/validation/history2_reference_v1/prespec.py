"""Read only accepted control JSON; freeze sample selection before any financial body."""
from hashlib import sha256
import json
from pathlib import Path

HERE=Path(__file__).resolve().parent
PIPELINE=HERE.parents[1]
PROJECT=PIPELINE.parent
NUM=PROJECT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
READY=PIPELINE/'history2_shared_201001_v1/READY.json'
SHARED=READY.parent/'shared'
FIRST=PIPELINE/'cross26_qualification_shortcircuit_candidate/HISTORY2_FIRST_READSET.json'
REFERENCE=NUM/'C_V24独立真实数学复算_v1/reference.py'


def need(ok,why):
    if not ok:
        raise ValueError(why)


def wire(x):
    return (json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()


def pin(p,raw=None):
    if raw is None:
        raw=p.read_bytes()
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())


def read(ref):
    p=Path(ref['path'])
    need(p.resolve()==p and p.is_relative_to(PROJECT) and 'dependency_windows' not in p.name
         and p.stat().st_size==ref['bytes'],'EXACT_PINNED_INPUT_PATH')
    with p.open('rb') as f:
        raw=f.read(ref['bytes']+1)
    need(pin(p,raw)==ref,'EXACT_PINNED_INPUT_BYTES')
    return raw


def doc(ref):
    return json.loads(read(ref))


def known(p,h):
    ref=pin(p)
    need(ref['sha256']==h,'FROZEN_CONTROL_OR_REFERENCE')
    return ref


def controls():
    first=known(FIRST,'d9dbe9e6f9a32f9a7319d4f3eba1a227558b959cf8249c8d7e1f35eddc383d11')
    top=known(READY,'a8544ef45e0f14b38fd5af925ee630490ee6a8af9199c7bbfb3ad9c3458eb50b')
    a,b=doc(first),doc(top)
    prepared=doc(b['shared'])
    manifest=doc(prepared['manifest'])
    parts=doc(prepared['part_index'])
    index=doc(prepared['node_index'])
    need(manifest['factor_values']==0 and b['effects'] is False and a['output_ids']==index['output_ids']
         and len(set(a['output_ids']))==2595 and a['planned_keys']==5190
         and len(parts['parts'])==177 and len(index['nodes'])==18,'EXACT_SHARED_SCOPE')
    return a,b,prepared,manifest,parts,index,dict(first=first,root_ready=top,shared_ready=b['shared'],
                    manifest=prepared['manifest'],part_index=prepared['part_index'],node_index=prepared['node_index'])


def make():
    a,b,prepared,m,parts,index,pins=controls()
    ids=sorted(a['output_ids'],key=lambda v:int(v.split(':')[1]))
    chosen=[]
    strata=[]
    for i in range(8):
        span=ids[i*len(ids)//8:(i+1)*len(ids)//8]
        picked=sorted(span,key=lambda n:sha256(('HISTORY2_201001_REPRESENTATIVE_V1|'+n).encode()).hexdigest())[:3]
        chosen.extend(picked)
        strata.append(dict(start=span[0],end=span[-1],candidate_count=len(span),picked=picked))
    keys=[[a['period'],s,n,a['clock']] for s in a['source_ids'] for n in ids]
    sample=[[a['period'],s,n,a['clock']] for s in a['source_ids'] for n in sorted(chosen)]
    refs=[m['members'][x] for x in ('nodes.npz','reference_evidence.json.gz','session_calendar.csv.gz')]
    for part,d in sorted(parts['parts'].items()):
        for name in ('facts','quality','keys','binding'):
            r=d['files'][name]
            path=Path(r['path'])
            need(path.is_relative_to(SHARED) and m['members'][str(path.relative_to(SHARED))]==r
                 and path.stat().st_size==r['bytes'],'SINGLE_SHARED_BODY_SCOPE')
            refs.append(r)
    need(len(refs)==len({r['path'] for r in refs})==711 and sum(r['bytes'] for r in refs)<(32<<20),
         'EXACT_SHARED_BODY_READ_BUDGET')
    source=known(REFERENCE,'f723e63ec756d119dfec90c1bf650e6b269651a3bba9ec13525e1b49cc5061f2')
    code={f:pin(HERE/f) for f in ('prespec.py','oracle.py','run.py','test_public.py')}
    result=dict(status='PRESPECIFIED_NO_FINANCIAL_BODY_OPENED',period=a['period'],signal=a['clock'],
         full_key_count=len(keys),full_key_sha256=sha256(wire(keys)).hexdigest(),sample_keys=sample,
         sample_24=sorted(chosen),strata=strata,pins=pins,selected_math=source,code=code,
         scopes=dict(strict='complete eligible historical rank/reference pool; unresolved required inputs hold',
              diagnostic='distinct observable reference subpool; never substitute for strict result'),
         formula=dict(rank_weights=[5,4,3,2,1],carry=[6,17],ratio='USD revenue exact Fraction',
              rd='own-cohort positive native RD/revenue before qcut; Decimal80 + independent 120 and QR; row lag 1..5 last8'),
         reference_nodes=list(index['nodes']),refs=refs,shared_bytes=sum(r['bytes'] for r in refs),
         tolerance={'rd_absolute':'1e-60','rd_relative':'0','rank_exact':True},source_original_reads=0,effects=False)
    with (HERE/'PRESPECIFIED_READY.json').open('xb') as f:f.write(wire(result))
    print(len(sample),len(refs),result['shared_bytes'],flush=True)


if __name__=='__main__':
    make()
