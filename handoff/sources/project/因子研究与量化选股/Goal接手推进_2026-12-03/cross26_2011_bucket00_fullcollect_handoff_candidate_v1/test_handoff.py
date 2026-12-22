import unittest,json,copy
import run as R
class Handoff(unittest.TestCase):
 def fixture(self):
  q=R.doc(R.pin(R.Q/'QUEUE.json'));started=R.doc(R.pin(R.Q/'DRIVER_STARTED_13942.json'));release=R.doc(started['root_execution_release']);binding=dict(owner={'pid':started['pid'],'identity':started['identity']},remaining_release=started['root_execution_release']);done=[dict(status='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE',validated_group={'ARTIFICIAL':i})for i in range(8)];prefix=R.doc(q['prefix_adoption'])['validation'];t=dict(status='ROOT_SELECTED_SEGMENTS_NATIVE_CHECKED_NOT_FULL_YEAR_OR_POST',full_year_checked=False,formal_credit=0,completed=[d['validated_group']for d in done],prefix_group=prefix);return binding,started,release,q,t,done
 def test_exact_metadata_terminal_contract_only(self):R.terminal_contract(*self.fixture())
 def test_pid_reuse_rejected(self):
  with self.assertRaisesRegex(ValueError,'PID_REUSED'):R.owner_identity({'identity':[13942,'ORIGINAL']},(13942,'OTHER'))
 def test_owner_gone_is_not_forged_wait_zero(self):self.assertFalse(R.owner_identity({'identity':[13942,'ORIGINAL']},None))
 def test_not_all_eight_rejected(self):
  a=list(self.fixture());a[4]['completed'].pop()
  with self.assertRaisesRegex(ValueError,'EIGHT_SEGMENT'):R.terminal_contract(*a)
 def test_changed_root_selection_rejected(self):
  a=list(self.fixture());a[2]['allowed_segments']=a[2]['allowed_segments'][:1]
  with self.assertRaisesRegex(ValueError,'EIGHT_ORIGINAL_SELECTED'):R.terminal_contract(*a)
 def test_duplicate_or_missing_offset_rejected(self):
  R.coverage_contract(list(range(0,252,8)),293202,312,312)
  for bad in [list(range(0,248,8)),list(range(0,252,8))+[0]]:
   with self.assertRaisesRegex(ValueError,'DISJOINT'):R.coverage_contract(bad,293202,312,312)
 def test_wrong_fullcase_count_rejected(self):
  with self.assertRaisesRegex(ValueError,'GOLD_CASES'):R.coverage_contract(list(range(0,252,8)),293202,311,312)
 def test_original_whole_budget_retained(self):
  with self.assertRaisesRegex(ValueError,'COMPRESSED_OUTPUT'):R.full_scope_output_budget({'caps':{'output_bytes':256<<20}},[{'bytes':256<<20}])
if __name__=='__main__':unittest.main()
