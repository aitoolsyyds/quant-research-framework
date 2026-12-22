"""Ask the unchanged original adapter for its request identity, without running compute."""
from importlib.util import module_from_spec,spec_from_file_location
from common import *

pinned = read(ORIGINAL/"PREFLIGHT.json")["generic_release"]
generic=match(pinned).with_name("generic.py")
descriptor=spec_from_file_location("_original_precedent",generic)
module=module_from_spec(descriptor)
descriptor.loader.exec_module(module)
module.release()
adapter=module.bound("adapter",ORIGINAL)
_,_,_,_,req,_,_,targets=adapter.basis(NATIVE)
need(req["component_keys"]==79632 and len(targets[NATIVE])==252,"ORIGINAL_YEAR_ID")
controls=["snapshot","production_profile","reference_only_profile","stc_profile","input_manifest_sha256","target_sha256"]
print(encoded(dict(generic_entry=pin(generic), generic_release=pinned,
                   original_values={k:req[k] for k in controls}, formulas_invoked=0)).decode())
