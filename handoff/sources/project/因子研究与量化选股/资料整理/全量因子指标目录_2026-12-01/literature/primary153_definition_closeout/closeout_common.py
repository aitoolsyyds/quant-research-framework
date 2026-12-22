"""Shared static source metadata only;no JKP module import or factor execution."""
from pathlib import Path
import ast,hashlib,json
ROOT=Path(__file__).resolve().parent
LIT=ROOT.parent
SRC=LIT/'sources/jkp'
AUX='src/jkp/data/aux_functions.py'
PIN='8477adf3071e5e79bcae18d0c11e2cf2fd1f84be'
CODE=(SRC/AUX).read_text();LINES=CODE.splitlines();TREE=ast.parse(CODE)
FUNCS={n.name:n for n in TREE.body if isinstance(n,ast.FunctionDef)}
CARDS=json.loads((LIT/'jkp153_root_reviewed_v3.json').read_text())
def bind(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def ref(fn):
 n=FUNCS[fn];return dict(function=fn,line_start=n.lineno,line_end=n.end_lineno,url=f'https://github.com/bkelly-lab/jkp-data/blob/{PIN}/{AUX}#L{n.lineno}-L{n.end_lineno}',source_file_sha256=hashlib.sha256(CODE.encode()).hexdigest())
def write(n,obj):(ROOT/n).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
