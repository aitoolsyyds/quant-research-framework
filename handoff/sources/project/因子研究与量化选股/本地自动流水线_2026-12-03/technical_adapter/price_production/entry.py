"""Synthetic registration for annual PRICE265 prefix continuity."""
import argparse
from datetime import date
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re

from batch import BASE, BASE_SHA, HERE, PLAN, PLAN_SHA, PROJECT, KEY, NativePrefix, require, runtime
from public_fixture import EXPECTED, NATIVE, ema_literal, fixture

STAGE='calculation_correctness_only'
TASK='price265-public-annual-prefix'
SYNTHETIC=HERE/'outputs'/'synthetic_run_v3'
BINDING={'scope':'ARTIFICIAL_ONLY','native':NATIVE,'version':'C94-v127-fixed-prefix'}
QUAL=PROJECT/'中控/新中控接手_2026-12-01/C136全日资格4024日采用索引_v1.json'
QUAL_SHA='0f951c8fc67124b1dd9e6b8717ee7d645c7856f46c58b2d8577e2e659fe61bfd'


def real_plan():
    raw=QUAL.read_bytes()
    require(sha256(raw).hexdigest()==QUAL_SHA,'ADOPTED_QUALIFICATION')
    q=json.loads(raw)
    years=[]
    for name,meta in sorted(q['years'].items()):
        years.append(dict(year=name,state='blocked',observations=meta['observations'],
                    eligible=meta['counts']['ELIGIBLE'],components=316,keys=meta['component_keys'],
                    mask_immutable_npz=meta['array'],mask_index=meta['index'],
                    reason='Missing registered real prepared-window carrier and independent annual numeric checker'))
    require(sum(y['keys'] for y in years)==q['technical_component_keys']==3243359220,'EXACT_FULL_AXIS')
    return dict(schema_version=1,stage=STAGE,efficacy_authorized=False,status='real_producer_not_registered',
                observations=4024,years=years,full_keys=q['technical_component_keys'],
                root_refs=[{'path':str(QUAL),'sha256':QUAL_SHA},{'path':str(BASE),'sha256':BASE_SHA},
                           {'path':str(PLAN),'sha256':PLAN_SHA}],
                real_price_calls=0,effects=False)


def produce():
    require(not SYNTHETIC.exists(),'SYNTHETIC_OUTPUT_ALREADY_OWNED')
    rt=runtime(artificial=True)
    core,_,api,_,checkpoint,_=rt
    cal,raw,prov,tasks,chosen=fixture(api.origin)
    SYNTHETIC.mkdir()
    d=SYNTHETIC/'warmup'
    d.mkdir()
    checkpoint.save(d,{NATIVE:raw},BINDING)
    prefix=NativePrefix.restore(rt,NATIVE,cal,d,BINDING,prov)
    refs=[]
    def sink(year,rows):
        pack,digest=core.encode_rows(rows)
        ref=core.put(SYNTHETIC/(year+'.rows.gz'),pack)
        refs.append(dict(year=year,keys=len(rows),canonical=digest,output=ref))
    prefix.emit_years(tasks,chosen,sink)
    require(sum(x['keys'] for x in refs)==1264,'SYNTHETIC_FULL_GRID')
    core.put(SYNTHETIC/'READY.json',core.wire(dict(fixture=True,stage=STAGE,snapshots=refs,
                 warmup=core.pin(d/'window_manifest.json'),keys=1264,effects=False,real_price_calls=0)))
    print('PRICE265_PUBLIC_CALCULATED years=3 keys=1264',flush=True)


def check():
    rt=runtime(artificial=True)
    core,_,api,_,_,_=rt
    cal,raw,prov,tasks,chosen=fixture(api.origin)
    ready=core.pin(SYNTHETIC/'READY.json')
    result=core.obj(ready)
    require(result['fixture'] is True and result['effects'] is False and result['keys']==1264 and
            result['warmup']==core.pin(SYNTHETIC/'warmup/window_manifest.json'),'SYNTHETIC_COMMIT_BINDING')
    rows=[]
    for x in result['snapshots']:
        require(Path(x['output']['path'])==SYNTHETIC/(x['year']+'.rows.gz'),'SYNTHETIC_YEAR_PATH')
        chunk=list(core.decode_rows(core.read(x['output'])))
        require(len(chunk)==x['keys'] and all(r['period_id'][:4]==x['year'] for r in chunk) and
                sha256(b''.join(core.wire(q)+b'\n' for q in chunk)).hexdigest()==x['canonical'],'YEAR_WIRE_VERSION')
        rows.extend(chunk)
    base=NativePrefix.prepare(rt,NATIVE,cal,raw,prov)
    full=base.rows(tasks,chosen)
    # A62 binds this hash to the entire prepared packet, which can
    # legitimately differ by dispatch width. Keep the original field in all
    # archived rows and check everything else bit-for-bit.
    packet_hash_differences=0
    for split,whole in zip(rows,full,strict=True):
        for record in (split,whole):
            require(re.fullmatch(r'[0-9a-f]{64}',record['input_hash']) is not None,'NO_PREPARED_INPUT_HASH')
        packet_hash_differences+=split['input_hash']!=whole['input_hash']
        comparable=lambda row:{k:v for k,v in row.items() if k!='input_hash'}
        require(core.wire(comparable(split))==core.wire(comparable(whole)),'DIVERGENT_RESULT_FIELDS_SPLIT_VS_WHOLE')
    require({x['period_id'] for x in rows}==set(EXPECTED) and len({tuple(x[k] for k in KEY) for x in rows})==1264,
            'MASK_OR_COMPONENT_GRID')
    lookup={(r['period_id'],r['source_id']):r for r in rows}
    require(lookup[chosen[0],'TALIB::EMA']['reason_codes']==['BEFORE_REGISTERED_SEED'],
            'PRESEED_STRUCTURAL_NULL')
    for endpoint in chosen[1:]:
        require(math.isclose(lookup[endpoint,'TALIB::EMA']['raw'],ema_literal(raw,endpoint),rel_tol=1e-12,abs_tol=1e-12)
                and lookup[endpoint,'TALIB::RSI']['raw']==100,'INDEPENDENT_SYNTHETIC_PREFIX_LITERAL')
    selected=['TALIB::EMA','TALIB::RSI']
    era=chosen[-2:]
    altered=[r for r in raw if r['date']!=date(2019,1,2)]
    gap=NativePrefix.prepare(rt,NATIVE,cal,altered,prov).rows(tasks,era,selected)
    require(len(gap)==4 and all(r['raw'] is None and 'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET' in r['reason_codes']
                              for r in gap),'EXCLUDED_SESSION_GAP_NOT_RESET')
    identity=os.environ.get('PIPELINE_TASK_IDENTITY',sha256(b'LOCAL_SYNTHETIC_PREFIX_TEST').hexdigest())
    report=dict(schema_version=1,task_id=TASK,task_identity=identity,status='passed',complete=True,
        scope=dict(mode='artificial',family='PRICE265-PUBLIC',stage=STAGE,efficacy_authorized=False,
                   sources=265,components=316,years=[2017,2018,2019]),
        observed=dict(counts=dict(structure=dict(mode='full',checked=1264,expected=1264,differences=0),
                                  numeric=dict(mode='prespecified_sample',checked=6,expected=6,differences=0),
                                  known_gap_cases=4,container_input_hash_differences=packet_hash_differences),
                      versions=dict(fixed=core.FIXED,production='owned-prefix-replay-v1'),
                      pins=[ready,result['warmup'],*[x['output'] for x in result['snapshots']]]),
        comparison=dict(mode='exact',passed=True),artifacts=[{'path':ready['path'],'sha256':ready['sha256']}],
        limitations=['仅合成，整段和年度调用复用同一冻结数学。','Qlib 使用固定单端点容器。原 input_hash 保留，按含完整上下文的容器指纹另记。','磁盘续接保存原始输入前缀，未声称 77 路递归寄存器可增量导入。'],
        stage=STAGE,efficacy_authorized=False)
    dest=os.environ.get('PIPELINE_RECEIPT')
    if dest:
        require(os.environ.get('PIPELINE_TASK_ID')==TASK and re.fullmatch(r'[0-9a-f]{64}',identity) is not None,
                'REGISTERED_SYNTHETIC_IDENTITY')
        p=Path(dest)
        require(p.is_absolute() and p.resolve()==p and p.is_relative_to(HERE),'OWNED_CHECK_RECEIPT_PATH')
        core.put(p,core.wire(report))
    print(core.wire(report).decode(),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=('compute-public','check-public','plan-full'))
    parser.add_argument('output',type=Path,nargs='?')
    args=parser.parse_args()
    if args.action!='plan-full':
        require(args.output==SYNTHETIC and args.output.resolve()==args.output,'EXACT_SYNTHETIC_OUTPUT')
    else:
        require(args.output is None,'NO_OUTPUT_ON_PLANNING')
    if args.action=='compute-public':
        produce()
    elif args.action=='check-public':
        check()
    else:
        print(json.dumps(real_plan(),ensure_ascii=False,sort_keys=True))


if __name__=='__main__':
    main()
