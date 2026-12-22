from pathlib import Path
import json,sys
import binding,compare
HERE=binding.HERE;G=HERE.parent;cache=binding.cache

def metadata():
 p=json.loads((HERE/'PLAN.json').read_bytes())
 for ref in p['pins']+json.loads((HERE/'CODE_RELEASE.json').read_bytes())['pins']:cache.checked(ref)
 own=Path(p['owner']);assert not(own/'production_output').exists(),'SCOPE_ALREADY_PRODUCED'
 for parent in [G/'cross26_2011_remaining_queue_v1/native',G/'cross26_2011_segmented_controller_candidate_v1/native']:
  assert not(parent/'cross26.05.2011/compute.launch.json').exists(),'BUCKET05_ALREADY_ATTEMPTED'
 for root in G.glob('cross26_2011_bucket05_segments*'):assert not any(root.glob('segments/*/COMPLETED.json')),'BUCKET05_SEGMENTS_ALREADY_ACCEPTED'
 proof=json.loads(Path(p['equivalence']['path']).read_bytes());assert proof['semantic_input_equivalent']and proof['source_spec_exact']and proof['pool_axis_and_original_unknown_preserved']and proof['full_reference_pool_confirmed']is False
 expected=p['adopted_cache_pins'];actual=[cache.pin(x)for x in sorted((binding.BASELINE/'node_cache').glob('*'))if x.is_file()];assert actual==expected,'ADOPTED_NODE_CACHE_BYTES_OR_MEMBERS_CHANGED'
 return p

def main():
 assert len(sys.argv)==3 and sys.argv[1:]in[['coldhit','cache037.coldhit']],'COLD_ONLY_NO_BASELINE_OR_NEW_NODE_MATH'
 p=metadata();result=binding.execute(metadata,compare.compare)('coldhit');assert metadata()['adopted_cache_pins']==p['adopted_cache_pins'];print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
