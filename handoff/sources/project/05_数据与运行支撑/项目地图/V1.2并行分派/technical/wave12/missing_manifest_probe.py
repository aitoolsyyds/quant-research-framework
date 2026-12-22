"""A real private payload-only interruption must not be considered a cache."""
from support import *
from trajectory_cache import InvalidCache,durable_link,restore,signature


def main():
    rt=runtime()
    auth=signature(rt)
    before,after=load(HERE/"PREFIX_PROOF.json")["phase_requests"][:2]
    trusted=load(HERE/"PRODUCER_CHECKPOINT.json")["active_result"]["manifest"]
    manifest=load(check_pin(trusted))
    source=check_pin(manifest["payload"])
    temp=HERE/"payload_only_interruption"
    temp.mkdir()
    payload=temp/"payload.json.gz"
    durable_link(temp,payload,source.read_bytes())
    missing=temp/"MANIFEST.json"
    lane,api=rt["lane"],rt["api"]
    scope=lane.MATCH.candidate.endpoint_scope(api,rt["bound"],rt["prov"],lane.PROFILE)
    with lane.MATCH.candidate.using_reuse(api,scope) as pool:
        try:
            restore(trusted|dict(path=str(missing)),temp,auth,before,after,scope,pool)
        except InvalidCache as err:
            need(isinstance(err.__cause__,FileNotFoundError) and not pool.trajectories and payload.is_file()
                 and not missing.exists(),"REJECT_MISSING_MANIFEST_WITH_EXISTING_PAYLOAD")
            result=save(HERE/"PAYLOAD_ONLY_REFUSAL.json",dict(status="PASS",raw_payload=pin(payload),
                    expected_manifest=str(missing),observed_exception=type(err.__cause__).__name__,
                    outputs=0,tainted_entries=0,scope_isolated=True))
            print(wire(result).decode())
            return
    raise ValueError("PAYLOAD_ONLY_WAS_ACCEPTED")


if __name__=="__main__":
    main()
