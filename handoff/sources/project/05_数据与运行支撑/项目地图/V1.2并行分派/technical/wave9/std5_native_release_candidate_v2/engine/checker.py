from collections import Counter
import json
from pathlib import Path
from annual_lane import MATCH, PRODUCER, expected_grid
from compact import need, read_committed
from wire_book import WireBook as Book

def check_product(base,req,spec,oracle,stc,checker,targets,out):
    _,codec,_,_=base.runtime(req)
    tally=Counter()
    samples={tuple(r['key']):r for r in oracle['expected_rows']+stc
             if int(r['key'][1].split(':')[1]) in targets and
                r['key'][0] in targets[int(r['key'][1].split(':')[1])]}
    wanted=req['original_prespecified_sample_count']
    need(len(samples)==wanted,'EXACT_CAPACITY_OR_FULL_B_SAMPLE_AXES')
    dependency_docs=json.loads(base.consume(oracle['ordered_dependencies'],16<<20))
    deps={tuple(r['key']):r['ordered_close_role_dependencies'] for r in dependency_docs if tuple(r['key']) in samples}
    need(deps.keys()==samples.keys(),'EXACT_B_LEAF_LISTS_FOR_SCOPE')
    cat={(s,c) for s,c in map(tuple,spec['catalog_components'])}
    found=set()
    root=base.obj(base.pin(out/'READY.json'))
    binding=base.obj(base.pin(out/'SCOPE.json'))
    expected=316*sum(len(d) for d in targets.values())
    need(root['binding']==binding and binding['schedule']==req['target_sha256']
         and binding['input']==req['input_manifest_sha256'] and root['keys']==expected and root['effects'] is False
         and [Path(ref['path']).parent.name for ref in root['natives']]==[str(n) for n in sorted(targets)],
         'CHECK_COMPLETE_BUCKET_NATIVE_INDEX')
    total=0
    for native,nref in zip(sorted(targets),root['natives'],strict=True):
        native_out=out/str(native)
        need(Path(nref['path'])==native_out/'READY.json','NATIVE_READY_PATH')
        nready=base.obj(nref)
        days=targets[native]
        order=list(reversed(range(0,len(days),req['chunk_days'])))
        need(len(nready['blocks'])==len(order) and nready['keys']==316*len(days)
             and nready['binding']==binding,'FULL_NATIVE_BLOCKS')
        book=Book(codec)
        coord=base.pin(native_out/'coordinate_window.parquet')
        window=codec.Window(codec.table_from_pin(coord,'window',16<<20))
        state=Counter()
        for offset,ref in zip(order,nready['blocks'],strict=True):
            bloc=native_out/f'block_{offset:03}'
            slots=days[offset:offset+req['chunk_days']]
            need(Path(ref['path'])==bloc/'COMMIT.json','NATIVE_BLOCK_PATH')
            cm=base.obj(ref)
            need(cm['binding']==binding and cm['native']==native and cm['dates']==slots and cm['window']==coord,
                 'NATIVE_BLOCK_IDENTITY_AND_COORDINATES')
            def visit(row):
                need(row['actual_available_at'] is row['actual_published_at'] is None,'ACTUAL_CLOCK_MUST_REMAIN_UNKNOWN')
                k=tuple(row[x] for x in PRODUCER.KEY)
                if k in samples:
                    need(k not in found,'DUPLICATE_B_SAMPLE')
                    MATCH.probe.CHECK.compare_sample(row,samples[k],deps[k],tol=oracle['tolerance'],
                                                    check_stc=checker.check_result_certificate)
                    found.add(k)
            keys,counts=read_committed(codec,cm,bloc,book,window,absorb=True,visit=visit)
            need(keys==expected_grid(cat,native,slots),'ALL_316_KEYS_EACH_DAY')
            total+=len(keys)
            state.update(counts)
        need(state==nready['states'],'NATIVE_STATUS_SUMMARY')
        tally.update(state)
    need(total==expected and tally==root['states'] and found==samples.keys(),'COMPLETE_BUCKET_AND_B_SAMPLE_CHECK')
    return dict(structure=dict(mode='full',checked=total,expected=expected,differences=0),
        numeric=dict(mode='prespecified_sample',checked=len(found),expected=wanted,differences=0))
