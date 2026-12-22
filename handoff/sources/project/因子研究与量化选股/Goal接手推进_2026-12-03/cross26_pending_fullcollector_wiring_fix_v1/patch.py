"""Private original seams only: correct supervisor path, dereference full_check pin, complete scope identity."""
from pathlib import Path
from types import FunctionType
import ast,builtins
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'cross26_2012_mixed_full_collection_v1'
def transform(original,edits):
 changed=original
 for old,new in edits:assert changed.count(old)==1,(old,changed.count(old));changed=changed.replace(old,new)
 inverse=changed
 for old,new in reversed(edits):assert inverse.count(new)==1;inverse=inverse.replace(new,old)
 assert ast.dump(ast.parse(inverse),include_attributes=False)==ast.dump(ast.parse(original),include_attributes=False)
 return changed

def run_main(namespace,grouped):
 tree=ast.parse((SOURCE/'run.py').read_text());node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='main');text=ast.get_source_segment((SOURCE/'run.py').read_text(),node);edits=[("source=H.parent/'fiscal_partial_recovery/supervise.py'","source=a.G/'fiscal_partial_recovery/supervise.py'")]
 if grouped:edits.append(('ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK','ROOT_SELECTED_CROSS_MIXED_FULL_SCOPE_CHECK'))
 ns=dict(namespace);exec(compile(transform(text,edits),str(H/'patch.py')+':only_supervisor_address_and_existing_scope_status','exec'),ns);return ns['main']

def recover_main(namespace,expected_keys,grouped):
 source=(SOURCE/'recover.py').read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.If)and ast.unparse(n.test)=="__name__ == '__main__'");text=ast.get_source_segment(source,node)
 old="summary=a.collector()(made['plan'],H/'collection');assert summary['composite']['keys']==279162 and summary['full_check']['independent_samples']==312 and summary['full_check']['differences']==0"
 new="summary=a.collector()(made['plan'],H/'collection');full=a.doc(summary['full_check']);assert summary['composite']['keys']==EXPECTED_KEYS and full['independent_samples']==312 and full['differences']==0"
 edits=[(old,new)]
 if grouped:edits.append(('ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK','ROOT_SELECTED_CROSS_MIXED_FULL_SCOPE_CHECK'))
 changed=transform(text,edits)
 def main():
  ns=dict(namespace,__name__='__main__',EXPECTED_KEYS=expected_keys);assert ns['sys'].argv[1:]==['check',ns['a'].NATIVE_TASK],'EXACT_CHECK_ONLY_NO_FIXTURE_OR_PRODUCTION';exec(compile(changed,str(H/'patch.py')+':only_full_check_pin_dereference_and_scope_fields','exec'),ns)
 return main

def formal_collect(namespace,expected_keys,root_scope,candidate_release):
 source=(SOURCE/'formal.py').read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='collect');text=ast.get_source_segment(source,node)
 edits=[("root['scope']==dict(bucket=0,year='2012')","dict(bucket=root['scope']['bucket'],year=root['scope']['year'])==(ROOT_SCOPE)"),('279162','EXPECTED_KEYS'),("a.pin(H/'RELEASE.json')","a.pin(CANDIDATE_RELEASE)")]
 # EXPECTED_KEYS appears twice in this original function; preserve exact occurrence count separately.
 original=text
 for old,new in edits:
  count=text.count(old);assert count==(2 if old=='279162'else 1),(old,count);text=text.replace(old,new)
 inverse=text
 for old,new in reversed(edits):inverse=inverse.replace(new,old)
 assert ast.dump(ast.parse(inverse),include_attributes=False)==ast.dump(ast.parse(original),include_attributes=False)
 assert "full['scope']==p['scope']==root['scope']"in text
 ns=dict(namespace,EXPECTED_KEYS=expected_keys,ROOT_SCOPE=root_scope,CANDIDATE_RELEASE=candidate_release);exec(compile(text,str(H/'patch.py')+':only_scope_identity_keys_release_metadata','exec'),ns);return ns['collect']
