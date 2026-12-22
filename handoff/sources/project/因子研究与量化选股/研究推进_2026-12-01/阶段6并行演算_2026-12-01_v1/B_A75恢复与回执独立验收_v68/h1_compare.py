"""Scope-specific H1 adapter over the frozen B66 decoder/comparison primitives."""
from collections import Counter
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
import json
import sys

H=Path(__file__).resolve().parent
N=H.parent
B66=N/'B_A73薄运行器独立验收_v66'
B65=N/'B_首完整桶年独立核验准备_v65'
C78=N/'C_A70月度61真实结果独验_v78'
B66_PIN='5518072c92b2dbad574088a6974ed8391a00430236ef5ae6ab2b3a70ee50dc36'
EXPECT_READY='73b36bad75f1ae05efb67845c0d9574bcd91c41d18996099483d9c66912fff11'
C78_PIN='57906567e7b436bce0f02fff96417da91c0fe442475536e6ce1f7ba4f52838d3'
A75_GUARD='74db390804b63ea87801abf18edb460c1de1b9b060500960d82b7671b19b0696'
A75_LAUNCHER='e8c63db6cdd9bddde2cee4a516db67bf9f3503de5176b08bf48f95009af5bafa'
A75_COMMIT='A75_COMPLETE_NATIVE_MICROBATCH_CHECKPOINT_V2'
PERIODS={f'2010{x:02d}' for x in range(1,7)}
PROFILE='A73_C79_BUCKET08_COMPLETE_2010_NEXT_CLOSE_PLUS_ONE_V1'


def need(x,why):
    if not x:raise ValueError(why)


def digest(x):return sha256(x).hexdigest()


def pinned(path,record):
    b=path.read_bytes()
    need(len(b)==record['bytes'] and digest(b)==record['sha256'],'FROZEN_QA_PIN:'+str(path))
    return b


def exact_module(name,p,b):
    spec=spec_from_file_location(name,p)
    m=module_from_spec(spec)
    sys.modules[name]=m
    exec(compile(b,str(p),'exec'),vars(m))
    return m


def prepare_static():
    b=(B66/'delivery_manifest.json').read_bytes()
    need(digest(b)==B66_PIN,'FROZEN_B66_MANIFEST')
    path=B66/'result_compare.py'
    ref=next(x for x in json.loads(b)['files'] if x['path']==str(path))
    b66=exact_module('_h1_frozen_b66_readback',path,pinned(path,ref))
    b=(B65/'EXPECTED_READY.json').read_bytes()
    need(digest(b)==EXPECT_READY,'FROZEN_B65_EXPECTED_READY')
    refs={x['relative_path']:x for x in json.loads(b)['files']}
    keys=json.loads(pinned(B65/'expected_keys36844.json',refs['expected_keys36844.json']))
    sample=json.loads(pinned(B65/'prespecified_sample1464.json',refs['prespecified_sample1464.json']))['keys']
    axes=json.loads(pinned(B65/'benchmark_axes.json',refs['benchmark_axes.json']))['monthly_axis']
    full={tuple(k) for k in keys if k[0] in PERIODS}
    wanted={tuple(k) for k in sample if k[0] in PERIODS}
    need(len(full)==18666 and len(wanted)==732 and wanted<=full,'EXACT_B65_H1_SCOPE')
    return b66,dict(full=full,sample=wanted,axes=axes,refs=refs,
                    full_sha256=digest(b66.canonical(sorted(full))),sample_sha256=digest(b66.canonical(sorted(wanted))))


def independent_core():
    """Controls only. Bind C78 to the adopted A75 output profile for evaluation."""
    m=(C78/'delivery_manifest.json').read_bytes()
    need(digest(m)==C78_PIN,'FROZEN_C78_MANIFEST')
    obj=json.loads(m)
    refs=obj.get('files') or obj['members']
    if isinstance(refs,dict):refs=refs.values()
    path=C78/'compare.py'
    ref=next(x for x in refs if Path(x.get('relative_path') or x.get('path')).name=='compare.py')
    core=exact_module('_h1_pinned_independent_C78',path,pinned(path,ref))
    core.SCOPE=PROFILE
    return core


def run_h1(b66,spec,part_controls,run_root,codec,geometry,reader,contracts,source,run_identity,
           expected_rows,expected_nodes,independent_index,leaf_clock,core):
    """Run after exact result graph and comparison readset are bound.

    The supplied leaf_clock is the independent source/calendar/reference
    resolver for an emitted row, including any modeled completion clock.
    This adapter never reads raw price input or A70 results.
    """
    need(len(part_controls)==11,'EXACT_ELEVEN_H1_COMMIT_CONTROLS')
    need(callable(leaf_clock),'INDEPENDENT_FULL_LEAF_CLOCK_RESOLVER')
    sample={}
    for e in expected_rows:
        k=tuple(e['key'])
        if k[0] in PERIODS:
            need(k not in sample,'DUPLICATE_FROZEN_EXPECTATION')
            sample[k]=e
    need(sample.keys()==spec['sample'],'EXACT_H1_732_NUMERIC_KEYS')
    graph=b66.ResultComparison(spec['full'],spec['axes'],contracts,origin='REAL',run_identity=run_identity)
    sidecars={}
    checked=set()
    seen_parts=set()
    mismatches={}
    for seq,part in enumerate(part_controls,1):
        name=f'H1_{seq:02d}'
        folder=run_root/'committed'/name
        path=Path(part['path'])
        need(path==folder/'commit.json' and path not in seen_parts,'CANONICAL_H1_PART')
        seen_parts.add(path)
        c=json.loads(reader.get(path,'control'))
        need(c['identity']==run_identity and c['phase']=='H1' and c['part']==name and
             c['commit_schema_version']==A75_COMMIT and c['commit_verifier_sha256']==A75_GUARD and
             c['checkpoint_launcher_sha256']==A75_LAUNCHER and c['no_intermediate_gzip'] is True,
             'EXACT_ACTIVE_A75_COMMIT')
        expected={k for k in spec['full'] if k[1] in part['native_ids']}
        need(len(expected)==part['keys'] and digest(b66.canonical(sorted(expected)))==part['key_sha256'],
             'C79_PART_EXPECTATIONS')
        for r in b66.decode_part(c,folder,run_root,codec,geometry,reader,sidecars,expected,'REAL'):
            graph.add(r)
            k=b66.key(r)
            need(b66.clock(r['latest_input_available_at'])==leaf_clock(r),
                 'MODEL_MAX_DEPENDENCY_CLOCK:'+str(k))
            if k in sample:
                core.check_expected(sample[k])
                failed,detail=core.compare_row(r,sample[k],independent_index,expected_nodes,source,run_identity)
                checked.add(k)
                if failed:mismatches[k]={'fields':failed,'detail':detail}
    graph.verify_complete()
    need(checked==spec['sample'],'EXACT_H1_NUMERIC_SAMPLE_FULFILLED')
    return dict(all_keys=len(graph.fingerprints),states=dict(graph.states),sample_keys=len(checked),
        actual_accepted=not mismatches,mismatches=mismatches,encoded_and_arrow_bytes=dict(reader.used))


if __name__=='__main__':
    b66,scope=prepare_static()
    core=independent_core()
    print(json.dumps({'status':'H1_STATIC_AND_CODE_BINDINGS_READY_NO_REAL_READS',
        'phase_keys':len(scope['full']),'numeric_keys':len(scope['sample']),
        'phase_key_sha256':scope['full_sha256'],'numeric_key_sha256':scope['sample_sha256'],
        'independent_core_scope':core.SCOPE}),flush=True)
