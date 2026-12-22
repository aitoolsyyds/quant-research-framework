"""Extract original v2 pure state lookup and classification AST; never execute its main/writer."""
from pathlib import Path
import ast,hashlib,json
ROOT=Path(__file__).resolve().parent
SOURCE=ROOT.parents[3]/'因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2/build_membership_v2.py'
text=SOURCE.read_text();tree=ast.parse(text);functions={n.name:n for n in tree.body if isinstance(n,ast.FunctionDef)}
main=functions['main'];outer=next(n for n in main.body if isinstance(n,ast.For) and ast.unparse(n.iter)=='master');inner=next(n for n in outer.body if isinstance(n,ast.For))
pre=[]
for node in outer.body:
 if node is inner:break
 pre.append(node)
classification=[];collect=False
for node in inner.body:
 if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='vr' for t in node.targets):collect=True
 if collect:classification.append(node)
 if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='eligible' for t in node.targets):break
assert classification and ast.unparse(classification[-1]).startswith('eligible =')
body=ast.parse('life=ctx.life\nexchanges=ctx.exchanges\nsics=ctx.sics\nvenue_bad=ctx.venue_bad\nsic_bad=ctx.sic_bad\nunit_perms=ctx.unit_perms').body+pre+classification
body+=ast.parse("return dict(sym=sym,pid=pid,lr=lr,start=start,end=end,sep=sep,category=category,vr=vr,sr=sr,sic=sic,venue=venue,reason=reason,uncertain=uncertain,eligible=eligible)").body
function=ast.FunctionDef(name='classify_v2',args=ast.arguments(posonlyargs=[],args=[ast.arg(arg='r'),ast.arg(arg='ctx'),ast.arg(arg='day')],kwonlyargs=[],kw_defaults=[],defaults=[]),body=body,decorator_list=[])
function=ast.fix_missing_locations(function)
pure='"""Pinned pure v2 predicates; stats, price loading and old filesystem writes omitted."""\nimport bisect\n\n'
pure+='\n\n'.join(ast.get_source_segment(text,functions[n]) for n in ['code','state'])+'\n\n'+ast.unparse(function)+'\n'
(ROOT/'legacy_v2_rule.py').write_text(pure)
(ROOT/'rule_extraction.json').write_text(json.dumps({'source':str(SOURCE),'source_sha256':hashlib.sha256(SOURCE.read_bytes()).hexdigest(),'pure_functions':['code','state'],'original_outer_preparation_lines':[pre[0].lineno,pre[-1].end_lineno],'original_classification_lines':[classification[0].lineno,classification[-1].end_lineno],'transformation':'AST-preserved original preamble and reason branch order; bind existing source context; remove only monthly schedule loop/count accumulation/price diagnostics/output writers','predicate_changes':False,'old_main_executed':False},ensure_ascii=False,indent=2)+'\n')
