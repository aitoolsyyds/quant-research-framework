"""Exact two-native source-role binding; original production math unchanged."""
import ast
from pathlib import Path

def bind(runner):
 p=Path(runner.__file__);raw=p.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='raw_by_date');source=ast.get_source_segment(raw,node);old='q["source_namespace_id"]==1';assert source.count(old)==1;source=source.replace(old,'q["source_namespace_id"]==(2 if native in {641563,641950} else 1)');exec(compile(source,str(p)+':exact_two_native_overlay_namespace','exec'),vars(runner))
