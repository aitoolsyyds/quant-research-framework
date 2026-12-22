"""Exact original resume/post-resume statements with complete audited private namespace."""
from pathlib import Path
from types import CodeType
import ast,copy,dis,builtins

def compile_resume(annual_path,namespace):
    tree=ast.parse(Path(annual_path).read_text());run=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='run');branch=next(n for n in ast.walk(run)if isinstance(n,ast.If)and ast.unparse(n.test)=='dest.exists()');loop=next(n for n in ast.walk(run)if isinstance(n,ast.For)and ast.unparse(n.iter)=='order')
    texts=["need(k == grid, 'RESUME_FULL_COMPONENT_GRID')","owned_blocks.append(core.pin(dest / 'COMMIT.json'))","ncounts.update(hit)","total += len(grid)"]
    post=[]
    for text in texts:
        nodes=[n for n in loop.body if ast.unparse(n)==text]
        if len(nodes)!=1:raise ValueError('EXACT_ORIGINAL_RESUME_POST_SITE:'+text)
        post.append(copy.deepcopy(nodes[0]))
    original=copy.deepcopy(branch.body);prefix=ast.parse('resumed=0\ntotal=0\nowned_blocks=[]\nncounts=Counter()').body
    body=prefix+copy.deepcopy(original)+post+ast.parse('return dict(keys=k,states=hit,commit=commit,resumed=resumed,total=total,ncounts=dict(ncounts),owned_blocks=owned_blocks)').body
    fn=ast.FunctionDef(name='restore_once',args=ast.arguments(posonlyargs=[],args=[],kwonlyargs=[],kw_defaults=[],defaults=[]),body=body,decorator_list=[]);ast.fix_missing_locations(fn)
    ns=dict(namespace,__builtins__=vars(builtins));exec(compile(ast.Module(body=[fn],type_ignores=[]),str(annual_path)+':EXACT_READONLY_RESUME_WITH_POST_CLOSURE','exec'),ns);function=ns['restore_once'];proof=audit(function.__code__,ns)
    return function,dict(original_resume_ast=ast.dump(ast.Module(body=original,type_ignores=[]),include_attributes=False),original_post_ast=ast.dump(ast.Module(body=post,type_ignores=[]),include_attributes=False),namespace_audit=proof,original_comparisons_unchanged=True)

def audit(code,namespace,parent_cells=frozenset()):
    globals_used=sorted({n.argval for n in dis.get_instructions(code)if n.opname in ['LOAD_GLOBAL','LOAD_NAME']});missing=[n for n in globals_used if n not in namespace and n not in vars(builtins)]
    if missing:raise ValueError('MISSING_RESUME_GLOBALS:'+','.join(missing))
    free=sorted(set(code.co_freevars)-set(parent_cells))
    if free:raise ValueError('UNBOUND_NESTED_FREEVARS:'+','.join(free))
    children=[audit(c,namespace,set(code.co_cellvars)|set(code.co_freevars))for c in code.co_consts if isinstance(c,CodeType)]
    return dict(code_name=code.co_name,load_globals=globals_used,freevars=list(code.co_freevars),cellvars=list(code.co_cellvars),children=children,all_names_resolved=True)

def readonly_function(path,name,namespace):
    tree=ast.parse(Path(path).read_text());node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name);ns=dict(namespace,__builtins__=vars(builtins));exec(compile(ast.Module(body=[node],type_ignores=[]),str(path)+':UNCHANGED_READONLY_FUNCTION','exec'),ns);function=ns[name];return function,audit(function.__code__,ns)
