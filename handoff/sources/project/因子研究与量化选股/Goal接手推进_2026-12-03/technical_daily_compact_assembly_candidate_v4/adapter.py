"""Isolated annual scheduling adaptation; original numerical call AST stays intact."""
import ast,copy,inspect
from assembly import CompactDays

def bind(original_run):
    tree=ast.parse(inspect.getsource(original_run));fn=copy.deepcopy(tree.body[0]);sites=[]
    for node in ast.walk(fn):
        if isinstance(node,ast.If) and ast.unparse(node.test)=='dest.exists()':sites.append(node)
    if len(sites)!=1:raise ValueError('EXACT_COMMITTED_BLOCK_BRANCH')
    branch=sites[0];old=copy.deepcopy(branch.orelse)
    if ast.unparse(old[0])!='rows = []' or not isinstance(old[1],ast.For) or ast.unparse(old[1].iter)!='reversed(blk)':raise ValueError('EXACT_ORIGINAL_BLOCK_START')
    pack=[i for i,n in enumerate(old) if ast.unparse(n)=='compact = book.pack(tables)']
    if pack!=[9]:raise ValueError('EXACT_BLOCK_ENCODER_BOUNDARY')
    dayloop=copy.deepcopy(old[1]);before=ast.dump(dayloop,include_attributes=False)
    dayloop.body+=ast.parse("""
core.validate_rows(rows,plan,{})
need({tuple(r[k] for k in KEY) for r in rows}==expected_grid(catalog,native,[day]) and len(rows)==len(expected_grid(catalog,native,[day])),'FULL_ACTUAL_DAILY_GRID')
daily.add(rows)
rows=[]
""").body
    start=ast.parse("""
need(reference is None,'WHOLE_BLOCK_REFERENCE_HOOK_NOT_SUPPORTED_BY_DAILY_COMPACT_CANDIDATE')
daily=CompactDays(codec,book,win,folder/('.daily_compact_'+uuid4().hex))
rows=[]
""").body
    end=ast.parse("""
compact,hash_expected,actual_grid=daily.finish()
need(actual_grid==grid,'FULL_ACTUAL_OUTPUT_GRID')
commit=metadata|dict(keys=len(grid),canonical=hash_expected,states=dict(Counter(compact['facts']['status'].to_pylist())))
""").body
    branch.orelse=start+[dayloop]+end+copy.deepcopy(old[10:])
    # Restoration proves every original statement outside this explicit lifecycle/encoding region unchanged.
    restored=copy.deepcopy(fn)
    target=next(n for n in ast.walk(restored) if isinstance(n,ast.If) and ast.unparse(n.test)=='dest.exists()');target.orelse=old
    if ast.dump(restored,include_attributes=False)!=ast.dump(tree.body[0],include_attributes=False):raise ValueError('OUTSIDE_LIFECYCLE_REGION_CHANGED')
    if ast.dump(ast.For(target=dayloop.target,iter=dayloop.iter,body=dayloop.body[:-4],orelse=dayloop.orelse,type_comment=dayloop.type_comment),include_attributes=False)!=before:raise ValueError('ORIGINAL_DAY_NUMERICAL_CALLS_CHANGED')
    # Cleanup is outside original math and only after original full readback/grid+rename.
    blocks=[n for n in ast.walk(fn) if isinstance(n,ast.For) and ast.unparse(n.iter)=='order']
    if len(blocks)!=1:raise ValueError('EXACT_BLOCK_LOOP_FOR_SUCCESS_CLEANUP')
    loop=blocks[0];loop.body.insert(0,ast.parse('daily=None').body[0])
    sites=[i for i,n in enumerate(loop.body) if isinstance(n,ast.Expr) and ast.unparse(n).startswith("need(k == grid,")]
    if len(sites)!=1:raise ValueError('EXACT_FULL_READBACK_GRID_CHECK')
    loop.body.insert(sites[0]+1,ast.parse("if daily is not None: event(dict(event='DAILY_CANONICAL_SPOOL_REMOVED',**daily.cleanup_published(dest,commit,k,hit)))").body[0])
    ast.fix_missing_locations(fn);ns=dict(original_run.__globals__,CompactDays=CompactDays);exec(compile(ast.Module(body=[fn],type_ignores=[]),original_run.__code__.co_filename+':daily_compact_lifecycle_only','exec'),ns)
    return ns[original_run.__name__]
