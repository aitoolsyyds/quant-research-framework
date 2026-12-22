"""Single frozen-v4 builder AST tail fix; no math, publication or module mutation."""
from pathlib import Path
import ast,copy,inspect,hashlib

def bind(original_bind):
    """Return a private v4-compatible bind(original_run), with one exact delete fix."""
    source=inspect.getsource(original_bind)
    tree=ast.parse(source);node=copy.deepcopy(tree.body[0]);baseline=copy.deepcopy(node)
    sites=[i for i,n in enumerate(node.body)if isinstance(n,ast.Expr)and ast.unparse(n)=='ast.fix_missing_locations(fn)']
    if len(sites)!=1:raise ValueError('EXACT_V4_PRECOMPILE_SITE')
    index=sites[0];node.body.insert(index,ast.parse('fn=PRIVATE_TAIL_FIX(fn)').body[0])
    restored=copy.deepcopy(node);del restored.body[index]
    if ast.dump(restored,include_attributes=False)!=ast.dump(baseline,include_attributes=False):raise ValueError('V4_BUILDER_OTHER_AST_CHANGED')
    proofs=[]
    def fix(fn):
        changed=copy.deepcopy(fn);before=copy.deepcopy(fn)
        deletes=[n for n in ast.walk(changed)if isinstance(n,ast.Delete)and ast.unparse(n)=='del compact, tables, t']
        if len(deletes)!=1:raise ValueError('EXACT_SINGLE_ORIGINAL_TAIL_DELETE')
        target=deletes[0];old=copy.deepcopy(target.targets);target.targets=[x for x in target.targets if not(isinstance(x,ast.Name)and x.id=='tables')]
        if ast.unparse(target)!='del compact, t':raise ValueError('EXACT_FIXED_DELETE')
        # Restore precisely this node, independently of node location/line numbers.
        reverse=copy.deepcopy(changed);targets=[n for n in ast.walk(reverse)if isinstance(n,ast.Delete)and ast.unparse(n)=='del compact, t']
        if len(targets)!=1:raise ValueError('EXACT_REVERSE_TAIL_SITE')
        targets[0].targets=old
        if ast.dump(reverse,include_attributes=False)!=ast.dump(before,include_attributes=False):raise ValueError('DAILY_GENERATED_AST_CHANGED_BEYOND_DELETE')
        proofs.append(dict(before_ast_sha256=hashlib.sha256(ast.dump(before,include_attributes=False).encode()).hexdigest(),after_ast_sha256=hashlib.sha256(ast.dump(changed,include_attributes=False).encode()).hexdigest(),reverse_ast_exact=True,changed_sites=1,before='del compact, tables, t',after='del compact, t'))
        return changed
    ns=dict(original_bind.__globals__,PRIVATE_TAIL_FIX=fix);ast.fix_missing_locations(node)
    exec(compile(ast.Module(body=[node],type_ignores=[]),original_bind.__code__.co_filename+':PRIVATE_TAIL_DELETE_BUILDER','exec'),ns)
    private=ns[original_bind.__name__]
    def patched(original_run):
        before=len(proofs);result=private(original_run)
        if len(proofs)!=before+1:raise ValueError('ONE_REAL_GENERATED_AST_PROOF')
        result._tail_delete_fix_proof=copy.deepcopy(proofs[-1])
        return result
    return patched
