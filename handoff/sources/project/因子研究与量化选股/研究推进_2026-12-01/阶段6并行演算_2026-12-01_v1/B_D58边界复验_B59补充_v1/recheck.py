"""Independently reproduce the D58 review cases without loading any real values."""
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from hashlib import sha256
import ast
import json
import os
from pathlib import Path
import resource
import sys
from time import monotonic
import traceback
from types import MappingProxyType, ModuleType, SimpleNamespace
from zoneinfo import ZoneInfo

import pyarrow as pa

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
A=N/'B_D58财报供给独立验收_v59'
Q=N/'B_D57财报输入独立验收_v58'
D=N/'D_财报162四锚点计算接入_v59'
reads=0
checks=[]
phase='control'


def ck(label,condition):
    if not condition:
        raise AssertionError(label)
    checks.append(label)


def sha(buf):
    return sha256(memoryview(buf)).hexdigest()


def data(path,expected=None):
    global reads
    ck('guarded control size:'+path.name,reads+path.stat().st_size<=32*2**20)
    raw=path.read_bytes()
    reads+=len(raw)
    if expected:
        ck('frozen SHA:'+path.name,sha(raw)==expected)
    return raw


def load(name,path,code):
    m=ModuleType(name)
    m.__file__=str(path)
    sys.modules[name]=m
    exec(compile(code,str(path),'exec'),vars(m))
    return m


def frozen_functions(path, pin, names, scope):
    raw=data(path,pin)
    nodes=[x for x in ast.parse(raw).body if isinstance(x,ast.FunctionDef) and x.name in names]
    ck('exact pure definitions selected:'+path.parent.name,{x.name for x in nodes}==set(names))
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),'exec'),scope)
    return scope


def selector_only():
    """Use the untouched pure source definitions, without the full formula bootstrap."""
    d31=frozen_functions(N/'D_财报155上下文缺失与合并修复_v31/fiscal_context.py',
        '4e0aa787f2db92f78e22180ab3b7a888c22a77d4d5fceb089c19a23d0ea991ce',('aware','number'),
        dict(datetime=datetime,Decimal=Decimal,InvalidOperation=InvalidOperation,F=Fraction))
    d31=SimpleNamespace(aware=d31['aware'],number=d31['number'])
    d49=frozen_functions(N/'D_财报162跨日期人工输入适配_v49/adapter.py',
        '72f501d9be9c11f0d90a7cae0178788abb7ecb39ffe928ad91169fb21d7ffa03',('_visible_cell',),
        dict(D31=d31,MappingProxyType=MappingProxyType))
    d51=frozen_functions(N/'D_财报非依赖通知解除修复_v51/adapter.py',
        'c17e955fc2067ead532a977abc822c3f41c1c34da48b9b0c1420f04df88a89c7',('select_with_clearance',),
        dict(aware=d31.aware,original_select=d49['_visible_cell'],MappingProxyType=MappingProxyType))
    # The targeted D59 context methods own their implementation. None of the
    # invoked methods uses base-class initialization, formulas or model().
    base=SimpleNamespace(Context=object,FIELD_UNION=('assets',),ACCOUNTING=('ARY','ARQ'),date=date,D31=d31)
    return SimpleNamespace(base=base,select_with_clearance=d51['select_with_clearance'])


def no_pure_io(event,args):
    if phase=='pure' and event in ('open','subprocess.Popen','socket.connect','os.system'):
        raise RuntimeError('HIDDEN_IO:'+event)


def result_row(out):
    return dict(state=out['state'],reason=out['reason'],ordinals=out['version_ordinals'],
                decimal=str(out['value']),clock=out.get('selection_clock'))


def run():
    global phase
    main_book=json.loads(data(A/'delivery_manifest.json','732172210ddc9c62b84d866a248b9d10472501fc3b63d01c9f4af6bcbf64e254'))
    am={p['relative_path']:p for p in main_book['files']}
    n=load('native_supply',A/'native_supply.py',data(A/'native_supply.py',am['native_supply.py']['sha256']))
    orig=load('_frozen_original_d58_fixture',A/'test_native_shape.py',
              data(A/'test_native_shape.py',am['test_native_shape.py']['sha256']))
    # Permit the test's write scope only in this new folder. The functions and
    # public dependency allowlist are the frozen ones. No original test re-run.
    orig.H=H
    orig.ALLOWED.update((A/'native_supply.py',A/'test_native_shape.py'))
    rb=json.loads(data(D/'delivery_manifest.json','644209bac4957559872928532bd91be07550dc9fc09703e5d935d9ae384dde46'))
    dp=next(x for x in rb['files'] if Path(x['path']).name=='bridge.py')
    bridge=load('_d59_selected_cell_boundary',D/'bridge.py',data(D/'bridge.py',dp['sha256']))
    orig.ALLOWED.add(D/'bridge.py')
    native_receipt_path=CTL/'Claude_D58财报供给公开代码审查原生结果_v1.json'
    receipt_bytes=data(native_receipt_path)
    receipt=json.loads(receipt_bytes)
    rr=receipt['result']
    tr=rr['tool_trace']
    ck('Claude receipt shows exactly three completed successful public file reads',
       receipt['job']=='76019b22-eb0c-485b-a887-287d2e24494b' and receipt['exit_code']==0
       and rr['native_session_id']=='3e4e9749-a1a0-4067-87d2-5d4add459655'
       and len(tr)==3 and all(x['tool']=='Read' and x['completed'] and not x['is_error'] for x in tr)
       and {Path(x['input']['file_path']).name for x in tr}=={'native_supply.py','test_native_shape.py','adapter.py'})
    b58manifest=json.loads(data(Q/'delivery_manifest.json','4379679b060aa0a5a2036b93649940420b0fc66dc57ec39c07be355b5160a9ad'))
    qfiles={x['relative_path']:x for x in b58manifest['files']}
    qa=json.loads(data(Q/'qa_summary.json',qfiles['qa_summary.json']['sha256']))
    qsource=data(Q/'verify.py',qfiles['verify.py']['sha256']).decode()
    d57root=json.loads(data(CTL/'D57财报事实质量输入独立中控限定验收_v1.json'))
    ck('trusted fixed D57 independent evidence enforces exactly one candidate claim',
       'len(ask)==1 and not l[' in qsource and 'len(rs)==len(r[' in qsource
       and '609_direct_113_held_and_no_historical_currency_guesses' in qa['primitive_core_assertions']
       and d57root['independent_manifest_sha256']=='4379679b060aa0a5a2036b93649940420b0fc66dc57ec39c07be355b5160a9ad'
       and qa['local_input_semantics']['held_decoded_native_mismatch']==113)
    # Arrow may initialize its installed pandas adapter when building the fixture.
    # The zero-I/O assertion is for the actual supply, context and selector calls.
    f,q,c,e,s=orig.fixture()
    for table in (f,q,c):
        table.to_pylist()  # Initialize Arrow's installed timezone codec before the pure calls.
    d51=selector_only()
    phase='pure'
    if pa.cpu_count()!=2 or pa.io_thread_count()!=2:
        raise RuntimeError('THREAD_LIMIT_NOT_SET')
    k=('SHARADAR:101','ARY',date(2019,12,31))
    unit=dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis=n.DECIMAL_BASIS)
    assets=lambda rows,when:n.visible_field(rows,'assets',unit,orig.dt(when),d51.select_with_clearance)
    signal=orig.dt('2020-11-08')
    def reset_fact(field,val):
        rows=f.to_pylist()
        ix=next(i for i,x in enumerate(rows) if x[n.ORD]==2)
        rows[ix][field]=val
        return pa.Table.from_pylist(rows,schema=f.schema)
    def reset_evidence(change):
        copy=deepcopy(e)
        row=next(x for x in copy if x[n.ORD]==2)
        change(row)
        return copy
    cases=[
        ('native_key_state_OTHER',reset_fact('native_key_state','OTHER'),e,'HELD_NATIVE_REPORT_ENTITY_SCOPE'),
        ('same_native_unknown_currency',f,reset_evidence(lambda r:r['candidate_native_states'][0].update(snapshot_currency=None)),
            'HELD_SNAPSHOT_CURRENCY_UNBOUND'),
        ('same_native_lexeme_conflict',f,reset_evidence(lambda r:r.update(source_key_context_equal=False)),
            'HELD_FACT_AND_KEY_LEXEME_CONFLICT'),
    ]
    negatives=[]
    for name,facts,ev,expected_diag in cases:
        idx,diag=n.bind_tables(facts,q,c,ev,s,origin='ARTIFICIAL')
        warning=next(r for r in diag if r['ordinal']==2)
        before=assets(idx[k],'2020-11-05')
        after=assets(idx[k],'2020-11-08')
        reports,_=bridge.grouped_index(n,(facts,q,c),ev,s,'ARTIFICIAL')
        ctx=bridge.context_class(n,d51)(k[0],signal,reports[k[0]],s,{'assets':unit},'ARTIFICIAL',(),())
        adapted=ctx._cell(k[1],k[2].isoformat(),'assets')
        ck('independent pre-publication old vintage valid:'+name,
            before['state']=='VALID' and before['version_ordinals']==[1])
        ck('same-native bad latest omitted, old value observed also in D59 context:'+name,
            warning['state']==expected_diag and warning['clock']==orig.dt('2020-11-06')
            and after['state']==adapted['state']=='VALID' and after['version_ordinals']==adapted['version_ordinals']==[1]
            and [r['ordinal'] for r in adapted['source_rows']]==[1] and 2 not in [r['ordinal'] for r in idx[k]])
        negatives.append(dict(case=name,missing_ordinal=2,diagnostic=warning['state'],
            bad_vintage_assumed_clock=warning['clock'].isoformat(),observed_after=result_row(after),
            d59_context_after=result_row(adapted),expected_after=dict(state='HELD_UNKNOWN',not_old_VALID=True,
                  preserve_affected_ordinal=2, preserve_affected_field_locator=True)))

    idx,diag=n.bind_tables(f,q,c,e,s,origin='ARTIFICIAL')
    normal=assets(idx[k],'2020-11-08')
    synthetic_art=next(r for r in idx[k] if r['ordinal']==1)
    synthetic_wrong_origin=dict(next(r for r in idx[k] if r['ordinal']==2),origin='REAL')
    mixed=assets([synthetic_art,synthetic_wrong_origin],'2020-11-08')
    ck('low-level visible_field drops provenance fields and accepts a mixed-marker synthetic probe',
       not {'origin','currency','entity_boundary'}.intersection(normal)
       and mixed['state']=='VALID' and mixed['version_ordinals']==[2] and 'origin' not in mixed)
    reports,diagnostics=bridge.grouped_index(n,(f,q,c),e,s,'ARTIFICIAL')
    units={'assets':unit}
    ctx=bridge.context_class(n,d51)(k[0],signal,reports[k[0]],s,units,'ARTIFICIAL',(),())
    row=ctx.select(('assets',))[k[1],k[2].isoformat()]
    cell=ctx.cells(row,k[1],k[2].isoformat(),('assets',))['assets']
    ref=cell['refs'][0]['source_ref']
    ck('D59 single-bound input restores input origin and selected snapshot entity limits in cell provenance',
       {x['origin'] for rr in reports[k[0]].values() for x in rr}=={'ARTIFICIAL'}
       and ref['input_origin']=='ARTIFICIAL' and
       ref['used_versions'][0]['issuer_currency_basis']['historical_entity_claim'] is False
       and ref['used_versions'][0]['issuer_currency_basis']['historical_currency_claim'] is False)

    notice=dict(locator='ARTIFICIAL:N1',available_at=orig.dt('2020-11-12').isoformat(),
                resolution_locator='D57:999:assets',resolution_at=orig.dt('2021-01-07').isoformat())
    visible=[dict(locator='D57:1:assets',filing_day='2020-01-29',known_at=orig.dt('2020-01-30').isoformat(),
                available_at=orig.dt('2020-01-30').isoformat(),quality='VALID',value=synthetic_art['fact']['assets'])]
    try:
        d51.select_with_clearance(visible,[notice],orig.dt('2021-01-07'))
    except StopIteration:
        ck('direct D51 missing resolution locator raises StopIteration',True)
    else:
        raise AssertionError('D51 missing resolution locator not reproduced')
    guarded={k1:v for k1,v in notice.items() if k1!='resolution_at'}
    guarded['report_field_key']=k+('assets',)
    observed=n.visible_field(idx[k],'assets',unit,orig.dt('2021-01-07'),d51.select_with_clearance,(guarded,))
    ck('D58 path never supplies missing resolution at a valid timestamp, returns active-notice hold',
       observed['state']=='REJECTED_NONRELIANCE' and observed['notice_locators']==['ARTIFICIAL:N1'])

    copies=deepcopy(e)
    one=next(x for x in copies if x[n.ORD]==1)
    one['candidate_native_states'].append(deepcopy(one['candidate_native_states'][0]))
    z,_=n.bind_tables(f,q,c,copies,s,origin='ARTIFICIAL')
    duplicated=assets(z[k],'2020-01-30')
    ck('duplicate claim creates duplicate ordinal and false latest filing ambiguity in D58',
        duplicated['state']=='HELD_UNKNOWN' and duplicated['reason']=='AMBIGUOUS_LATEST_FILING'
        and duplicated['version_ordinals']==[1,1])
    phase='write'
    return dict(status='INDEPENDENT_REPRODUCTION_CONFIRMS_B59_NO_GO',same_native_dropped_latest=negatives,
      low_level_provenance={'mixed_marker_reproduced':True,'mixed_markers_only_artificial_not_retagged_real_payload':True,
         'D59_grouped_index_and_one_context_cell_replayed':True,'D59_fixed_real_runner_uses_signed_single_packet':True,
         'production_mixed_origin_not_observed':True,'D59_used_exact_context_methods_without_inherited_formulas':True},
      D51={'direct_missing_locator_StopIteration':True,'normal_D58_path_returns':'REJECTED_NONRELIANCE',
           'not_reproduced_through_normal_D58_call':True},
      duplicate={'malformed_claim_reproduced':True,'D57_accepted_fixed_scope_uniqueness_reused_from_B58':True,
                 'real_candidate_rows_reread':0},
      external_model_calls_this_QA=0,real_parquet_numeric_opens=0,formula_executions=0,
      Claude_review_receipt=dict(path=str(native_receipt_path),sha256=sha(receipt_bytes),job=receipt['job'],native_session=rr['native_session_id'],reads=len(tr)))


if __name__=='__main__':
    started=monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    sys.addaudithook(no_pure_io)
    runtime_control=0
    try:
        out=run()
    except BaseException:
        phase='write'
        out=dict(status='ERROR',traceback=traceback.format_exc())
    out.update(pid=os.getpid(),checks=checks,measured_control_bytes=reads+runtime_control,elapsed_seconds=monotonic()-started,
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        time=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),threads=[pa.cpu_count(),pa.io_thread_count()])
    with (H/'result.json').open('x') as f:
        json.dump(out,f,ensure_ascii=False,indent=2)
        f.write('\n')
    print(json.dumps({k:out[k] for k in ('status','pid','measured_control_bytes','peak_rss_bytes')},ensure_ascii=False))
    if out['status']=='ERROR':
        raise SystemExit(out['traceback'])
    assert out['measured_control_bytes']<=32*2**20 and out['peak_rss_bytes']<=2**30
