"""Private original-code adapters. No live jobs, source files or outputs are altered."""
import ast
import copy
import hashlib
from pathlib import Path


def pin(path):
    p=Path(path); b=p.read_bytes()
    return {'path':str(p.absolute()),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}


def checked(ref):
    p=Path(ref['path'])
    if pin(p)!=ref: raise ValueError('SOURCE_PIN_DRIFT')
    return p


def offsets(values, total, chunk=8, maximum=2):
    if type(total) is not int or total<1 or chunk!=8: raise ValueError('EXACT_ORIGINAL_OUTPUT_AXIS')
    if not isinstance(values,(list,tuple)) or not 1<=len(values)<=maximum: raise ValueError('BOUNDED_OFFSETS')
    if any(type(x) is not int or x not in range(0,total,chunk) for x in values): raise ValueError('ORIGINAL_BLOCK_OFFSET')
    if list(values)!=sorted(set(values)): raise ValueError('UNIQUE_ORDERED_OFFSETS')
    return tuple(values)


def segment_compute(original, selected):
    """Change offset iteration and segment terminal only; every block-body AST is identical."""
    path=checked(original); tree=ast.parse(path.read_text())
    fn=copy.deepcopy(next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='compute'))
    loops=[n for n in fn.body if isinstance(n,ast.For) and ast.unparse(n.iter)=='range(0, len(output), chunk)']
    if len(loops)!=1: raise ValueError('EXACT_ONE_ENDPOINT_LOOP')
    loop=loops[0]; before=ast.dump(ast.Module(body=loop.body,type_ignores=[]))
    loop.iter=ast.parse('SELECT_OFFSETS(SELECTED, len(output), chunk)',mode='eval').body
    # Original complete-key test now uses selected block schedules, while full output/core.schedules stay unchanged.
    terminal=next(n for n in fn.body if isinstance(n,ast.Expr) and 'complete_registered_keys' in ast.unparse(n))
    expected='sum(len(x["output_ids"]) for i in SELECTED for x in output[i:i+chunk])*len(sources)'
    terminal.value.args[0].comparators[0]=ast.parse(expected,mode='eval').body
    ret=fn.body[-1]
    if not isinstance(ret,ast.Return) or not isinstance(ret.value,ast.Call): raise ValueError('EXACT_READY_RETURN')
    ret.value.args[0]=ast.parse('out/"SEGMENT_READY.json"',mode='eval').body
    record=ret.value.args[1]
    if not isinstance(record,ast.Call): raise ValueError('EXACT_READY_RECORD')
    for kw in record.keywords:
        if kw.arg=='status': kw.value=ast.Constant('SEGMENT_COMPUTED_PENDING_ORIGINAL_ASSERTIONS')
    record.keywords.extend([ast.keyword(arg='offsets',value=ast.Name(id='SELECTED',ctx=ast.Load())),ast.keyword(arg='full_output_endpoints',value=ast.parse('len(output)',mode='eval').body)])
    if ast.dump(ast.Module(body=loop.body,type_ignores=[]))!=before: raise ValueError('MATH_OR_WIRE_BODY_CHANGED')
    ast.fix_missing_locations(fn)
    return compile(ast.Module(body=[fn],type_ignores=[]),str(path)+':bounded_offsets_private','exec'), {'SELECTED':tuple(selected),'SELECT_OFFSETS':offsets}, before


def partial_checker(source, days):
    """Original streaming checker assertions; project grid/frozen samples to immutable block dates."""
    tree=ast.parse(source); fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='compare')
    changes=[]
    for i,n in enumerate(list(fn.body)):
        if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='sample' for t in n.targets):
            fn.body.insert(fn.body.index(n)+1,ast.parse('sample={k:v for k,v in sample.items() if k[0] in SEGMENT_DAYS}').body[0]); changes.append('sample')
        elif isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='grid' for t in n.targets):
            fn.body.insert(fn.body.index(n)+1,ast.parse('grid={k for k in grid if k[0] in SEGMENT_DAYS}').body[0]);changes.append('grid')
        elif isinstance(n,ast.Expr) and 'unique_expected_samples' in ast.unparse(n):
            # Gold remains unique and nonempty before projection; a block may contain zero preselected cases.
            n.value.args[0]=ast.parse('len({tuple(p["key"]) for p in g["values"]})==len(g["values"]) and len(g["values"])>0',mode='eval').body
            changes.append('projected_zero_sample_allowed')
    if sorted(changes)!=sorted(['sample','grid','projected_zero_sample_allowed']): raise ValueError('EXACT_CHECKER_PROJECTION_SITES')
    receipts=[n for n in ast.walk(fn) if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='dict' and any(k.arg=='independent_samples' for k in n.keywords)]
    if len(receipts)!=1: raise ValueError('EXACT_PARTIAL_RECEIPT_SITE')
    for k in receipts[0].keywords:
        if k.arg=='status': k.value=ast.Constant('PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE')
        if k.arg=='complete': k.value=ast.Constant(False)
    receipts[0].keywords.append(ast.keyword(arg='selected_days',value=ast.parse('sorted(SEGMENT_DAYS)',mode='eval').body))
    # Caller supplies a metadata-only virtual RESULT_READY with actual pinned pairs. No source file is overwritten.
    ast.fix_missing_locations(fn)
    return compile(ast.Module(body=[fn],type_ignores=[]),'<original_stream_compare:fixed_block_projection>','exec'),{'SEGMENT_DAYS':frozenset(days)}


def composite_provenance(inherited, segments, expected_offsets, merge_pid):
    """Validate evidence categories; never turn failed old compute into native0."""
    expected=list(expected_offsets)
    if expected!=sorted(set(expected)) or not expected: raise ValueError('FULL_OFFSETS')
    actual=[]; entries=[]
    for old in inherited:
        if old['kind']!='FAILED_ORIGINAL_PREFIX' or old['validation_status']!='ORIGINAL_ASSERTIONS_PASSED_FOR_FIXED_BLOCKS': raise ValueError('UNACCEPTED_OLD_PREFIX')
        exit=old['exit']
        if exit['source']!='OWN_SUBPROCESS_WAIT' or exit['native_exit']==0: raise ValueError('EXPECTED_REAL_ORIGINAL_FAILURE')
        if not old['launch_bound'] or not old['input_code_request_bound']: raise ValueError('PREFIX_IDENTITY_BINDING')
        actual.extend(old['offsets']);entries.append(old)
    for new in segments:
        e=new['exit'];ready=new['ready']
        if new['kind']!='NEW_NATIVE_SEGMENT' or e['source']!='OWN_SUBPROCESS_WAIT' or e['native_exit']!=0 or e['reason'] is not None: raise ValueError('SEGMENT_NATIVE_FAILED')
        if e['pid']!=ready['native_pid'] or ready['offsets']!=new['offsets'] or not new['identity_bound']: raise ValueError('SEGMENT_NATIVE_IDENTITY')
        if new['validation_status']!='ORIGINAL_ASSERTIONS_PASSED_FOR_FIXED_BLOCKS': raise ValueError('SEGMENT_UNCHECKED')
        actual.extend(new['offsets']);entries.append(new)
    if sorted(actual)!=expected or len(actual)!=len(set(actual)): raise ValueError('EXACT_DISJOINT_FULL_COVERAGE')
    if type(merge_pid) is not int or merge_pid<=0: raise ValueError('METADATA_PID')
    return dict(kind='COMPOSITE_METADATA_NOT_SINGLE_NATIVE_COMPUTE',metadata_merge_pid=merge_pid,entries=entries,offsets=expected,original_failure_preserved=bool(inherited),formal_credit=0)
