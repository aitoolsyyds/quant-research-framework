"""Actual abrupt writer exit, read-only snapshots and disjoint native-owner locks."""
import subprocess
from shared import *
from active_cache import ActiveCache,CacheMiss
from phase_adapter import anchor_checker

DIR=HERE/"lifecycle"
N1=192707
N2=192771
YEAR="2010"


def store(native,root=None):
    return ActiveCache(root or DIR/"active",dict(native=native,year=YEAR,binding="mock infrastructure fixture, not factor data"))


def anchor(key):
    return dict(test_only=True,key=key)


def permitted(x):
    return x.get("test_only") is True and x["key"] in {"first","second","third"}


def publish(target,version,*,fail=False):
    opts=dict(anchor=anchor(version),verify_anchor=permitted,payload=("bytes-for-"+version).encode(),expanded_bytes=300)
    if fail:
        opts["after_sync"]=lambda:os._exit(72)
    return target.publish(**opts)


def child(which,native):
    a=store(native)
    try:
        result=publish(a,"second",fail=(which=="crash"))
    except CacheMiss as failure:
        print(str(failure))
        return 75
    print(wire(result).decode())
    return 0


def reject(label,why,op,observations):
    try:
        op()
    except CacheMiss as exc:
        need(why in str(exc),"OTHER_REJECTION "+str(exc))
        observations.append(dict(test=label,actual=str(exc),status="rejected"))
    else:
        raise ValueError("MISSING_REJECTION "+label)


def main():
    DIR.mkdir()
    first,other=store(N1),store(N2)
    initial=publish(first,"first")
    verified=pin(first.active)
    argv=[str(PY),"-B",str(Path(__file__).resolve()),"child"]
    failed=subprocess.run(argv+["crash",str(N1)],capture_output=True,text=True,check=False,timeout=10)
    need(failed.returncode==72 and first.staged.exists() and pin(first.active)==verified,"ACTUAL_ABRUPT_WRITER_BEFORE_REPLACE")
    pending=pin(first.staged)
    header,body=first.read(verify_anchor=permitted)
    need(header["producer_anchor"]==anchor("first") and body==b"bytes-for-first"
         and (pin(first.active),pin(first.staged))==(verified,pending),"READ_ONLY_PRIOR_WHILE_NEW_UNCOMMITTED")
    with first.writer():
        contention=subprocess.run(argv+["normal",str(N1)],capture_output=True,text=True,check=False,timeout=10)
        disjoint=subprocess.run(argv+["normal",str(N2)],capture_output=True,text=True,check=False,timeout=10)
    need(contention.returncode==75 and "ACTIVE_CACHE_WRITER_BUSY" in contention.stdout and disjoint.returncode==0
         and pin(first.active)==verified and other.read(verify_anchor=permitted)[1]==b"bytes-for-second",
         "REAL_DISJOINT_SECURITY_VALID_AND_REAL_SAME_OWNER_EXCLUDED")
    new=publish(first,"second")
    repeat=publish(first,"second")
    need(new["changed"] and not repeat["changed"] and repeat["written_bytes"]==0 and not first.staged.exists(),
         "ATOMIC_RECOVERY_REPLACES_ONLY_OWN_STAGED_ONCE")
    observations=[]
    transplant=store(N2,DIR/"tamper")
    transplant.path.mkdir(parents=True)
    copied(first.active,transplant.active)
    reject("physically copied other security", "CACHE_WRONG_ACTIVE_SCOPE_OR_VERSION",
           lambda:transplant.read(verify_anchor=permitted),observations)
    reject("read with uncommitted anchor", "CACHE_ANCHOR_NOT_COMMITTED",
           lambda:first.read(verify_anchor=lambda _:False),observations)
    reject("retire without accepted terminal proof","CACHE_OWNER_NOT_TERMINALLY_ACCEPTED",
           lambda:first.retire({"terminal":False},verify_terminal=lambda terminal,_:terminal["terminal"]),observations)
    copied(first.active,DIR/"good.retained.cache")
    damaged=store(N1,DIR/"truncated")
    damaged.path.mkdir(parents=True)
    with damaged.active.open("xb") as f:
        f.write(first.active.read_bytes()[:-1])
    reject("payload truncated","CACHE_COMPRESSED_AND_EXPANDED_BOUND",
           lambda:damaged.read(verify_anchor=permitted),observations)
    root=DIR/"anchor_fixture"
    path=root/"block_248"
    path.mkdir(parents=True)
    binding={"frozen_scope":"toy checker only"}
    doc=dict(native=N1,binding=binding,keys=1264,dates=["2010-12-28","2010-12-29","2010-12-30","2010-12-31"],
             canonical="toy accepted",tables={str(n):None for n in range(7)})
    write(path/"COMMIT.json",doc)
    ref=dict(offset=248,through=doc["dates"][-1],native=N1,canonical=doc["canonical"],commit_sha256=pin(path/"COMMIT.json")["sha256"])
    need(anchor_checker(root,N1,binding,"2010-12-30")(ref) and
         not anchor_checker(root,N1,binding,"2010-12-31")(ref) and
         not anchor_checker(root,N1,binding,"2011-01-01")(ref),"CHECKED_STRICT_TRUNCATION_DIRECTION")
    first.retire({"terminal":True,"native":N1},
                 verify_terminal=lambda terminal,identity:terminal["terminal"] and terminal["native"]==identity["native"])
    need(not first.active.exists() and not first.staged.exists() and other.active.is_file(),"RETIRE_ONLY_TERMINAL_FIXTURE_OWNER")
    print(wire(write(DIR/"RESULT.json",dict(status="PASS",actual_child_exit=failed.returncode,
       same_owner_child_exit=contention.returncode,other_native_child_exit=disjoint.returncode,
       old_commit_kept_after_crash=True,read_only_bytes_unchanged=True,recovery=new,idempotent_repeat=repeat,
       rejected=observations,original_lock_touched=False,original_evidence_removed=False,
       earlier_endpoint_only=True,retired_only_accepted_fixture_scope=True,initial=initial))).decode())


if __name__=="__main__":
    if sys.argv[1:2]==["child"]:
        raise SystemExit(child(sys.argv[2],int(sys.argv[3])))
    main()
