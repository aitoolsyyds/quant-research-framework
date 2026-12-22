"""Read-side file SHA custody rejects substituted bytes with internally valid digests."""
from shared import *
from active_cache import ActiveCache,CacheMiss,encode


def main():
    base=HERE/"admission"
    base.mkdir()
    accepted=ActiveCache(base,dict(native=192707,year="2010",scope="test handoff"))
    anchor={"committed":True}
    verify=lambda a:a==anchor
    accepted.publish(anchor=anchor,verify_anchor=verify,payload=b"original checked payload",expanded_bytes=400)
    recorded=pin(accepted.active)
    good,body=accepted.read(verify_anchor=verify,expected_sha256=recorded["sha256"])
    need(body==b"original checked payload","REAL_READONLY_ACCEPTED_PIN")
    fake=b"other locally hashed payload"
    copied(accepted.active,base/"copied_before_tamper.cache")
    with accepted.active.open("wb") as out:
        out.write(encode(good|dict(payload_bytes=len(fake),payload_sha256=sha(fake)))+b"\n"+fake)
    try:
        accepted.read(verify_anchor=verify,expected_sha256=recorded["sha256"])
    except CacheMiss as exc:
        need(str(exc)=="CACHE_HANDOFF_SHA_DRIFT","EXPECTED_HANDOFF_DIGEST_REFUSAL")
        refused=str(exc)
    else:
        raise ValueError("SUBSTITUTED_BYTES_ACCEPTED")
    print(wire(write(base/"RESULT.json",dict(status="PASS_READONLY_TRUSTED_HANDOFF",known=recorded,
         valid_internal_digest_did_not_authorize_tamper=True,refused=refused,B_unchanged=True))).decode())


if __name__=="__main__":
    main()
