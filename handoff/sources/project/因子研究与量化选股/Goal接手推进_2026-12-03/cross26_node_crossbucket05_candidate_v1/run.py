"""Reuse adopted native supervisor; only coldhit may execute, ROOT review first."""
import sys
import binding,probe
if __name__=='__main__':
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','tests','coldhit'],'NO_BASELINE_OR_NEW_NODE_MATH'
 if sys.argv[1]=='preflight':probe.metadata();print('BUCKET05_EXACT_INPUT_AND_ADOPTED_NODE_PINS_PREFLIGHT0_NO_COLD_NO_MATH')
 else:
  runner=binding.load(binding.BASELINE/'run.py','_adopted_original_cache_supervisor');runner.HERE=binding.HERE;runner.main()
