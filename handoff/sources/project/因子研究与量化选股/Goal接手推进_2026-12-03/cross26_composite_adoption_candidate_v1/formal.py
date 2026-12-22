"""Original cross26 event/metric code + original shared atomic transaction; no post CLI."""
from pathlib import Path
from types import FunctionType
import ast,importlib.util,json,sys
H=Path(__file__).absolute().parent;G=H.parent;V=G/'cross26_block_continuation_candidate_v6'
sys.path.insert(0,str(V))
from adapter import pin,checked
from pair_validation import doc,need
from receipts import collect_receipt
SOURCE=G/'cross26_check_stream_v3/post.py'
spec=importlib.util.spec_from_file_location('_original_cross26_state_transaction',SOURCE);original=importlib.util.module_from_spec(spec);spec.loader.exec_module(original)
S,L=original.S,original.L;AXIS=original.AXIS;EVENT=original.EVENT;TOTAL=original.TOTAL
spec=importlib.util.spec_from_file_location('_original_single_event_post',G/'momrev_final_state_post_v1/post.py');single=importlib.util.module_from_spec(spec);spec.loader.exec_module(single)

def changes(ctl,state,records):
 need(len(records)<=1,'ONE_COMPOSITE_SCOPE_PER_TRANSACTION')
 if not records:return [],{}
 record=records[0];root=record['root_document'];task=record['task'];sample_count=record['prespecified_cases']
 tree=ast.parse(SOURCE.read_text());main=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='main');fn=next(n for n in main.body if isinstance(n,ast.FunctionDef)and n.name=='changes')
 class Samples(ast.NodeTransformer):
  count=0
  def visit_Dict(self,node):
   self.generic_visit(node)
   for i,k in enumerate(node.keys):
    if isinstance(k,ast.Constant)and k.value in {'prespecified_cases','samples'}and isinstance(node.values[i],ast.Constant)and node.values[i].value==312:node.values[i]=ast.Name(id='SAMPLE_COUNT',ctx=ast.Load());self.count+=1
   return node
  def visit_keyword(self,node):
   self.generic_visit(node)
   if node.arg in {'prespecified_cases','samples'}and isinstance(node.value,ast.Constant)and node.value.value==312:node.value=ast.Name(id='SAMPLE_COUNT',ctx=ast.Load());self.count+=1
   return node
 transform=Samples();fn=transform.visit(fn);need(transform.count==2,'EXACT_TWO_ORIGINAL_SAMPLE_LITERALS');ast.fix_missing_locations(fn)
 ns=vars(original)|dict(root=root,TASK=task,evidence=record['evidence'],SAMPLE_COUNT=sample_count)
 exec(compile(ast.Module(body=[fn],type_ignores=[]),str(SOURCE)+':actual_scope_sample_parameter_only','exec'),ns);return ns['changes'](ctl,state,records)

def collect():
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)
 path=H/'ROOT_BINDING.json'
 if not path.exists():return None
 binding=doc(pin(path));root=doc(binding['root']);need(root==binding['root_document'] and Path(binding['root']['path'])==H/'ROOT_FULL_SCOPE_ACCEPTANCE.json','EXACT_ROOT_COMPOSITE_BINDING')
 need(root['status']=='ROOT_CROSS26_COMPOSITE_FULL_SCOPE_STRUCTURE_AND_FIXED_CASES_ADOPTED_NOT_USABLE_FACTOR' and root['scope']['year']=='2011' and root['scope']['bucket']==0,'CURRENT_ZERO_SCOPE_ROOT')
 plan=doc(binding['collect_plan']);collection=doc(binding['collection']);e=doc(binding['collect_exit']);l=doc(binding['collect_launch']);argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(V/'execution.py'),'collect',binding['collect_plan_ref_file'],binding['collect_target']]
 need(json.loads(Path(binding['collect_plan_ref_file']).read_text())==binding['collect_plan'] and l['argv']==argv and e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid']==collection['metadata_merge_pid'] and e['identity']==l['identity'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'REAL_COMPOSITE_COLLECT_NATIVE_IDENTITY')
 need(binding['collection']==pin(Path(binding['collect_target'])/'COMPOSITE_COLLECTION.json'),'COLLECTION_ACTUAL_OWNER')
 full=doc(collection['full_check']);ready=collection['composite'];gold=doc(plan['gold']);sample_count=len(gold['values']);need(sample_count==gold['sample_count'],'ACTUAL_FROZEN_SAMPLE_COUNT')
 need(collection['status']=='FULL_COMPOSITE_ORIGINAL_STRUCTURE_AND_FIXED_SAMPLES_PENDING_ROOT_ADOPTION' and ready['request']==plan['request'] and ready['sources']==26 and full['status']=='passed' and full['complete'] is True and full['scope']==plan['scope'] and full['full_keys']==ready['keys']==plan['expected_keys']==root['keys'] and full['states']==ready['states']==root['states'] and full['independent_samples']==sample_count==root['prespecified_state_samples'] and full['differences']==0,'ORIGINAL_FULL_GRID_AND_ALL_FIXED_CASES')
 need(plan['scope']==root['scope'] and root['keys']==293202 and full['full_keys']==293202,'ACTUAL_CURRENT0_FULL_SCOPE_NOT_OTHER_BUCKET')
 need(root['finite_arithmetic_sample_cases']==root['accepted_usable_factor_definitions']==0 and root['all_keys_independent_arithmetic'] is False and root['efficacy_authorized'] is False and root['full_reference_pool_confirmed'] is False,'HONEST_STATE_NOT_FINITE_OR_EFFICACY')
 need(root['collection']==binding['collection'] and root['collect_exit']==binding['collect_exit'] and root['collect_launch']==binding['collect_launch'] and root['collect_plan']==binding['collect_plan'],'ROOT_ACTUAL_COMPOSITE_CHAIN')
 for group in plan['validated_groups']:
  proof=doc(group['proof']);collect_receipt(group,proof,doc(group['check_exit']),doc(group['check_launch']))
 for mapping in collection['source_member_mapping']:
  a=checked(mapping['original']);b=checked(mapping['merged']);need(mapping['original']['bytes']==mapping['merged']['bytes'] and mapping['original']['sha256']==mapping['merged']['sha256'],'EXACT_COMPOSITE_MEMBER_SOURCE')
 need(sum(ref['bytes']for ref in ready['files'])<doc(plan['request'])['caps']['output_bytes']==256<<20,'ORIGINAL_WHOLE_SCOPE_OUTPUT_BUDGET')
 return dict(task='cross26.00.2011',evidence=binding['root'],root_document=root,keys=root['keys'],states=root['states'],prespecified_cases=sample_count)

post_for_controller=FunctionType(single.post_for_controller.__code__,single.post_for_controller.__globals__|dict(collect=collect,changes=changes,AXIS=AXIS),single.post_for_controller.__name__)
def plan():
 record=collect();before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[record]if record else[])
 if added:need(changes(S.CTL,{'raw':after},[record])==([],{}),'ORIGINAL_IDEMPOTENT_TRANSACTION')
 return dict(status='READONLY_COMPOSITE_CROSS26_POST_PLAN',waiting_root_binding=record is None,eligible=added,official_write=False)
