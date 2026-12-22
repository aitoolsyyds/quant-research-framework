"""No-run tests against public real scope metadata and artificial output envelopes."""
import ast
from copy import deepcopy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import compare_a96 as q


def artificial_enveloper():
    p=q.B81/'product_envelope_qa.py'
    raw=q.pinned_delivery(q.B81,q.B81_MAN,p.name)
    fn,=[n for n in ast.parse(raw).body if getattr(n,'name','')=='envelope']
    env={'Path':Path}
    exec(compile(ast.Module(body=[fn],type_ignores=[]),str(p),'exec'),env)
    return env['envelope']


def artificial_delivery(year):
    root=q.A96/f'year_{year}'
    pin=lambda x:dict(path=str(x),bytes=11,sha256='f'*64)
    return dict(status='PRODUCED_AWAITING_B84_INDEPENDENT_COMPARISON',files=[
        pin(root/'production_result.json'),pin(q.A96/'native'/f'exit_{year}.json'),
        pin(q.A96/'native'/f'native_{year}.log')])


def rejected(fn):
    try:
        fn()
    except (ValueError,KeyError):
        return True
    raise AssertionError('EXPECTED_REJECTION')


def batch_mock(b,tmp):
    control=tmp/'control';control.mkdir()
    own=tmp/'new_output';own.mkdir()
    fake=SimpleNamespace(CTL=control,read=b.read)
    jobs=[]
    for year in (2011,2012):
        root=q.A96/f'year_{year}'; path=control/f'{year}.json'
        body=b.canonical(dict(B84_expected_ready_sha256=q.B84_READY,efficacy=False,years=[
            dict(year=year,manifest=dict(path=str(root/'delivery_manifest.json')),
                 production_result=dict(path=str(root/'production_result.json')))]))
        path.write_bytes(body)
        jobs.append(dict(path=str(path),bytes=len(body),sha256=b.digest(body)))
    calls=[]
    index=control/'index.json'
    def load(refs):
        body=b.canonical(dict(efficacy=False,parallel_comparators=1,readsets=refs))
        index.write_bytes(body);return b.digest(body)
    def simulate(args):
        label=Path(args[3]).stem
        calls.append(('start',label))
        def wait():
            calls.append(('finish',label))
            output=Path(args[-1]);output.mkdir()
            (output/'result.json').write_bytes(b.canonical(dict(
                status='PASS_A96_BUCKET00_ANNUAL_RESULTS',readset_sha256=args[4],years={label:{}})))
            return 0
        return SimpleNamespace(wait=wait,pid=1)
    with patch.object(q,'N',own), patch.object(q.subprocess,'Popen',simulate):
        assert q.batch(fake,index,load(jobs),q.H/'compare_a96.py')==0
        assert calls==[('start','2011'),('finish','2011'),('start','2012'),('finish','2012')]
        assert q.batch(fake,index,load(jobs),q.H/'compare_a96.py')==0
        assert len(calls)==4
        assert rejected(lambda:q.batch(fake,index,load(jobs+jobs[:1]),q.H/'compare_a96.py'))
        assert len(calls)==4


def main():
    b,v=q.setup();x,ax,bootstrap=v.load_b72();c=ax.Control()
    refs,builds,summaries,records=v.source_controls(c,ax)
    geom=x.prepared_geometry(c)
    assert set(geom['carrier_ranges'])=={'1','2'} and len(geom['carrier_ranges']['1'])==12
    collect=q.A96/'collect_a96.py'
    src=c.get(collect,'229069b4c09709872a0db0c7941dc58de9322075e21e2aab4a1c4863b399fd68')
    tree=ast.parse(src)
    sources={n.name:ast.unparse(n) for n in tree.body if isinstance(n,ast.FunctionDef)}
    assert 'PRODUCED_AWAITING_B84_INDEPENDENT_COMPARISON' in sources['completed_year']
    assert all(s in sources['completed_year'] for s in ("HERE / f'year_{year}'","f'exit_{year}.json'","f'native_{year}.log'","production_result.json"))
    annual=artificial_enveloper()
    tested={}
    for year,row in records.items():
        root=q.A96/f'year_{year}';meta=artificial_delivery(year)
        result=v.listed(meta,root)
        assert list(result)==['production_result.json'] and result['production_result.json']['path']==str(root/'production_result.json')
        fractured=deepcopy(meta);fractured['files'][2]['path']=str(root.parent/'native/unlisted.log')
        assert rejected(lambda:v.listed(fractured,root))
        product=annual(v,row,summaries[year],year)
        bound=v.check_product(product,row,summaries[year],year)
        assert len(bound[2])==summaries[year]['parts']
        assert rejected(lambda:v.check_product(dict(product,native_exit=1),row,summaries[year],year))
        assert rejected(lambda:v.check_product(dict(product,key_sha256='f'*64),row,summaries[year],year))
        assert rejected(lambda:v.check_product(dict(product,bucket=8),row,summaries[year],year))
        tested[year]=dict(parts=len(bound[2]),artificial_pin_list_size=len(product['output_pins']))
    with TemporaryDirectory(dir=q.H) as tmp:
        root=Path(tmp); p=root/'artificial_readset.json'
        y=2011; product=q.A96/f'year_{y}'
        fake=SimpleNamespace(CTL=root,read=b.read)
        doc=dict(status='ARTIFICIAL_PUBLIC_QA',B84_expected_ready_sha256=q.B84_READY,efficacy=False,years=[
            dict(year=y,manifest={'path':str(product/'delivery_manifest.json')},
                 production_result={'path':str(product/'production_result.json')})])
        def check(payload):
            raw=b.canonical(payload)
            p.write_bytes(raw)
            return q.controller_readset(fake,p,b.digest(raw))
        assert check(doc)[0]==[2011]
        assert rejected(lambda:check(dict(doc,status='METADATA_INVENTORY_NOT_A_READ_AUTHORITY')))
        assert rejected(lambda:check(dict(doc,efficacy=True)))
        assert rejected(lambda:check(dict(doc,B84_expected_ready_sha256='c'*64)))
        assert rejected(lambda:check(dict(doc,years=doc['years']*2)))
    with TemporaryDirectory(dir=q.H) as tmp:
        batch_mock(b,Path(tmp))
    payload_pre_public=sum(refs[n]['bytes'] for n in (
        'verified_input_v1/sample_prefix.parquet','expected_v1/expected_rows.jsonl.gz','expected_v1/dependency_nodes.jsonl.gz'))+301548
    assert payload_pre_public<32*2**20
    report=dict(status='PASS_A96_METADATA_AND_ARTIFICIAL_ENVELOPES',pid=os.getpid(),years=summaries,
        artificial_tests=tested,artificial_batch_sequential_resume_and_duplicates=3,artificial_readset_positives=1,artificial_readset_negatives=4,
        artificial_envelope_positives=len(tested)*2,artificial_envelope_negatives=len(tested)*4,
        data_body_opens=0,real_result_body_opens=0,oracle_payload_opens=0,original_market_opens=0,labels_or_effects=0,
        exact_support_source_contracts=61,exact_A94_D75_frames=700,all_61_no_history_sample=list(q.EARLY),
        frozen_b84_payload_and_refs_before_any_result_bytes=payload_pre_public,public_control_reads=c.events,
        metered_controls=c.bytes+bootstrap,peak_rss_bytes=v.rss(),runtime='.venv-qlib/bin/python')
    with (q.H/'public_qa_result.json').open('xb') as f:f.write(b.canonical(report)+b'\n')
    print(json.dumps({k:report[k] for k in ('status','pid','artificial_envelope_positives','artificial_envelope_negatives',
           'frozen_b84_payload_and_refs_before_any_result_bytes','metered_controls','peak_rss_bytes')},ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
