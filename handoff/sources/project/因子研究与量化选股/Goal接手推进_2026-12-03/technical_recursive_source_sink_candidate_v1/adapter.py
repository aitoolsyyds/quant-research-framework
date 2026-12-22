"""Private original C131 full77 scope, normalized per-source sink; no numerical change."""
import ast,copy,inspect,hashlib
SOURCE_SHA='bf72ffa30d27d2c084d4e23297a635efd56fc1472c31f80af2f28b80effcf187'

def bind(original_run,sink,observe=lambda *args:None):
    path=original_run.__code__.co_filename
    with open(path,'rb')as f:raw=f.read()
    if hashlib.sha256(raw).hexdigest()!=SOURCE_SHA:raise ValueError('EXACT_FROZEN_C131_SOURCE')
    fn=ast.parse(inspect.getsource(original_run)).body[0];original=copy.deepcopy(fn);edits=[]
    def lists(node,path=()):
        for field,value in ast.iter_fields(node):
            if isinstance(value,list):
                yield path+(field,),value
                for i,child in enumerate(value):
                    if isinstance(child,ast.AST):yield from lists(child,path+(field,i))
            elif isinstance(value,ast.AST):yield from lists(value,path+(field,))
    def replace(text,new):
        sites=[(path,items,i)for path,items in lists(fn)for i,n in enumerate(items)if isinstance(n,ast.stmt)and ast.unparse(n)==text]
        if len(sites)!=1:raise ValueError('EXACT_C131_SITE:'+text)
        path,items,i=sites[0];replacement=ast.parse(new).body;old=copy.deepcopy(items[i:i+1]);items[i:i+1]=replacement;edits.append((path,i,len(replacement),old))
    def insert_after(text,new):replace(text,text+'\n'+new)
    replace('out = {}','seen=set()')
    replace('scope = api.engine.bind(prepared, raw, sources)',"SINK_OBSERVE('bind_enter',None,None,0)\nscope=api.engine.bind(prepared,raw,sources)\nSINK_OBSERVE('bind_return',None,None,len(scope['schedules']))")
    replace('leaves = {}',"SINK_OBSERVE('leaves_enter',None,None,0)\nleaves={}")
    leaves=[n for n in ast.walk(fn)if isinstance(n,ast.For)and ast.unparse(n.iter)=='ctx.rows.items()']
    if len(leaves)!=1:raise ValueError('ONE_ORIGINAL_LEAVES_LOOP')
    insert_after(ast.unparse(leaves[0]),"SINK_OBSERVE('leaves_return',None,None,len(leaves))")
    replace('ctx.reset(security, q)',"source_rows=[]\nSINK_OBSERVE('source_enter',sid,day,0)\nctx.reset(security,q)")
    replace('records = engine.recursive.evaluate(rec, ctx, seed, engine.runtime)',"SINK_OBSERVE('operator_enter',sid,day,0)\ntry:\n    records=engine.recursive.evaluate(rec,ctx,seed,engine.runtime)\nexcept BaseException:\n    SINK_OBSERVE('operator_error',sid,day,0)\n    raise\nSINK_OBSERVE('operator_return',sid,day,len(records))")
    guards=[n for n in ast.walk(fn)if isinstance(n,ast.Expr)and 'key not in out'in ast.unparse(n)]
    if len(guards)!=1:raise ValueError('ONE_ORIGINAL_UNIQUE_COMPONENT_GUARD')
    text=ast.unparse(guards[0]);replace(text,text.replace('key not in out','key not in seen'))
    replace('out[key] = r','seen.add(key)\nsource_rows.append(r)')
    recordloops=[n for n in ast.walk(fn)if isinstance(n,ast.For)and ast.unparse(n.iter)=='records']
    if len(recordloops)!=1:raise ValueError('ONE_NORMALIZATION_LOOP')
    insert_after(ast.unparse(recordloops[0]),"SINK_OBSERVE('source_normalized',sid,day,len(source_rows))\nSOURCE_SINK(sid,day,source_rows)\nSINK_OBSERVE('source_saved',sid,day,len(source_rows))\nsource_rows.clear()\nrecords=record=r=certificate=identity=None\nSINK_OBSERVE('source_released',sid,day,0)")
    replace("need(set(out) == expect, 'EXACT_107_COMPONENT_GRID')","need(seen==expect,'EXACT_107_COMPONENT_GRID')")
    replace('return [out[k] for k in sorted(out)]',"return dict(keys=sorted(seen),complete=True,sources=len(sources),candidate_scope_sha256=scope_sha)")
    # Replay inverse list edits on an independent AST copy, in reverse chronological order.
    reverse=copy.deepcopy(fn)
    for edit_path,i,n,old in reversed(edits):
        items=reverse
        for field in edit_path:items=items[field]if isinstance(field,int)else getattr(items,field)
        items[i:i+n]=old
    if ast.dump(reverse,include_attributes=False)!=ast.dump(original,include_attributes=False):raise ValueError('ORIGINAL_AST_OUTSIDE_SINK_OBSERVATION_NOT_IDENTICAL')
    # Original kernel, normalization, profile, clocks and seed logic remain exact.
    def calls(tree,text):return [ast.dump(n,include_attributes=False)for n in ast.walk(tree)if isinstance(n,ast.Call)and ast.unparse(n.func)==text]
    unchanged=['boundary_anchor','api.prepare','api.engine.bind','engine.recursive.evaluate','engine._normalize','r.update','deepcopy','api.mod.digest']
    for name in unchanged:
        if calls(fn,name)!=calls(original,name):raise ValueError('ORIGINAL_NUMERICAL_OR_BINDING_CALL_CHANGED:'+name)
    namespace=dict(original_run.__globals__,SOURCE_SINK=sink,SINK_OBSERVE=observe);ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),path+':PRIVATE_FULL77_SOURCE_SINK','exec'),namespace);result=namespace[original_run.__name__]
    result._source_sink_proof=dict(source_sha256=SOURCE_SHA,before_ast_sha256=hashlib.sha256(ast.dump(original,include_attributes=False).encode()).hexdigest(),after_ast_sha256=hashlib.sha256(ast.dump(fn,include_attributes=False).encode()).hexdigest(),inverse_ast_exact=True,unchanged_calls=unchanged,full77_guard_unchanged=True,original_seed_scope_expect_hash_unchanged=True,original_pool_not_cleared=True,math_executed=False)
    return result
