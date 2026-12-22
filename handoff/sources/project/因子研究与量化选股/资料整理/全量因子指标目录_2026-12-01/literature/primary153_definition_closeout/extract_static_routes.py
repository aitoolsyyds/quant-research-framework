"""Only interprets literal metadata names/list comprehensions,never Polars or market values."""
from closeout_common import *

class Unresolved(Exception):pass
def literal(n,env):
 if isinstance(n,ast.Constant):return n.value
 if isinstance(n,ast.Name) and n.id in env:return env[n.id]
 if isinstance(n,(ast.List,ast.Tuple)):return [literal(x,env) for x in n.elts]
 if isinstance(n,ast.Dict):return {literal(k,env):literal(v,env) for k,v in zip(n.keys,n.values)}
 if isinstance(n,ast.JoinedStr):return ''.join(str(literal(x.value,env)) if isinstance(x,ast.FormattedValue) else x.value for x in n.values)
 if isinstance(n,ast.BinOp) and isinstance(n.op,ast.Add):return literal(n.left,env)+literal(n.right,env)
 if isinstance(n,ast.Call) and isinstance(n.func,ast.Attribute) and n.func.attr=='replace':return literal(n.func.value,env).replace(*[literal(x,env) for x in n.args])
 raise Unresolved(ast.unparse(n))

def rename(name):
 rules={'xrd':'rd','xsga':'sga','dlc':'debtst','dltt':'debtlt','oancf':'ocf','ppegt':'ppeg','ppent':'ppen','che':'cash','invt':'inv','rect':'rec','txt':'tax','ivao':'lti','ivst':'sti','sale_qtr':'saleq','ni_qtr':'niq','ocf_qtr':'ocfq'}
 for a,b in rules.items():
  if a in name:return name.replace(a,b,1)
 return name

def source_ref(fn,n):return dict(**ref(fn),call_line=n.lineno,call_end_line=n.end_lineno)

def extract_calls():
 rows=[]
 for fn,tree in FUNCS.items():
  env={}
  for stmt in tree.body:
   if isinstance(stmt,ast.Assign):
    try:v=literal(stmt.value,env)
    except Unresolved:continue
    for t in stmt.targets:
     if isinstance(t,ast.Name):env[t.id]=v
  def walk(n,context):
   if isinstance(n,ast.ListComp):
    contexts=[context]
    for gen in n.generators:
     new=[]
     for c in contexts:
      try:it=literal(gen.iter,c)
      except Unresolved:continue
      if not isinstance(gen.target,ast.Name):continue
      for v in it:new.append(dict(c,**{gen.target.id:v}))
     contexts=new
    for c in contexts:walk(n.elt,c)
    return
   if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id in ['safe_div','var_growth','chg_to_assets','chg_to_lagassets','chg_to_avgassets','scale_me','scale_mev']:
    primitive=n.func.id
    try:
     args=[literal(x,context) for x in n.args];kw={x.arg:literal(x.value,context) for x in n.keywords if x.arg}
     if primitive=='safe_div':
      if len(args)<3:raise Unresolved('signature')
      num,den,out=args[:3];mode=args[3] if len(args)>3 else kw.get('mode',1)
      item=dict(route='SAFE_DIV',raw_output=out,source_code=rename(out),direct_fields=[num,den]+(['fx'] if mode==5 else []),mode=mode,primitive=primitive)
     else:
      var=args[0] if args else kw.get('var_gr');base=var.replace('_x','');h=args[1] if len(args)>1 else kw.get('horizon')
      if primitive=='var_growth':out=f'{base}_gr{int(h)//12}';fields=[var]
      elif primitive=='chg_to_assets':out=f'{base}_gr{int(h)//12}a';fields=[var,'at_x']
      elif primitive in ['chg_to_lagassets','chg_to_avgassets']:out=f'{base}_gr1a';fields=[var,'at_x'];h=12
      elif primitive=='scale_me':out=f'{base}_me';fields=[var,'fx','me_company']
      else:out=f'{base}_mev';fields=[var,'fx','mev']
      item=dict(route='GENERATED_PRIMITIVE',raw_output=out,source_code=rename(out),direct_fields=fields,primitive=primitive,horizon_months=h)
     rows.append(dict(item,source_ref=source_ref(fn,n),literal_binding_context={k:v for k,v in context.items() if isinstance(v,str)}))
    except (Unresolved,TypeError,ValueError):pass
   for child in ast.iter_child_nodes(n):walk(child,context)
  walk(tree,env)
 # Same physical call can be found repeatedly in the broad scan only if a
 # comprehension expands to multiple distinct output names;dedupe exact records.
 unique={json.dumps([r['source_ref']['function'],r['source_ref']['call_line'],r['source_code'],r['direct_fields'],r.get('mode'),r.get('horizon_months')]):r for r in rows}
 return sorted(unique.values(),key=lambda x:(x['source_ref']['call_line'],x['source_code']))

def field_refs(n):
 refs=set()
 for c in ast.walk(n):
  if isinstance(c,ast.Call):
   fn=c.func.id if isinstance(c.func,ast.Name) else c.func.attr if isinstance(c.func,ast.Attribute) else ''
   if fn in ['col','sum_sas','sub_sas','safe_div']:
    for a in c.args[:2 if fn in ['sum_sas','sub_sas','safe_div'] else 1]:
     if isinstance(a,ast.Constant) and isinstance(a.value,str):refs.add(a.value)
   if fn=='coalesce':
    for a in c.args:
     for z in ast.walk(a):
      if isinstance(z,ast.Constant) and isinstance(z.value,str):refs.add(z.value)
 return sorted(refs)

def extract_fields():
 rows=[]
 for fn in ['add_helper_vars','standardized_accounting_data','create_acc_chars','add_me_data_and_compute_me_mev_mat_eqdur_vars','quality_minus_junk']:
  for node in ast.walk(FUNCS[fn]):
   if isinstance(node,ast.Call) and isinstance(node.func,ast.Attribute) and node.func.attr=='with_columns':
    for k in node.keywords:
     if not k.arg:continue
     rows.append(dict(function=fn,output_field=k.arg,source_line=k.value.lineno,end_line=k.value.end_lineno,expression_code=ast.get_source_segment(CODE,k.value),field_references=field_refs(k.value),source_ref=ref(fn),binding_level='ORDERED_UPSTREAM_ALTERNATIVE_EXPRESSION_NOT_ALL_REFERENCES_REQUIRED'))
 return sorted(rows,key=lambda x:x['source_line'])

def main():
 calls=extract_calls();fields=extract_fields();write('static_primitive_routes.json',calls);write('ordered_field_expression_paths.json',fields)
 write('source_bindings.json',dict(pin=PIN,source_files=[bind(SRC/AUX),bind(SRC/'src/jkp/data/main.py'),bind(SRC/'src/jkp/data/config.py'),bind(SRC/'documentation/documentation.tex')],readonly_cards=[bind(LIT/'jkp153_root_reviewed_v3.json'),bind(LIT/'extension/primary153_source_corrections_addendum.json')],extraction='Python ast parse and literal-name/list-comprehension substitution only;never imports jkp/Polars,loads datasets or evaluates financial expressions'))
 primary={x['source_code'] for x in CARDS};cs=[x for x in calls if x['source_code'] in primary]
 print(dict(primitive_calls=len(calls),primary_route_records=len(cs),primary_unique_routes=len({x['source_code'] for x in cs}),field_expressions=len(fields)))
if __name__=='__main__':main()
