"""Private persisted checkpoint for exactly the proven HT, MAMA and STC prefix."""
from contextlib import suppress
import gzip
from io import BytesIO
from uuid import uuid4

from support import *

LIMIT=24<<20
EXPANDED_LIMIT=96<<20
REVISION="PRICE265_RECURSIVE_PREFIX_CHECKPOINT_GZIP_CANDIDATE_V2"
ROLES=("HT_full","HT_frozen","HT_domain","STC_kernel","STC_interval","STC_export")


class InvalidCache(ValueError):
    pass


def guard(ok,reason):
    if not ok:
        raise InvalidCache(reason)


def signature(rt):
    module=rt["lane"].MATCH.candidate
    runtime=rt["api"].engine.runtime
    proof=load(HERE/"PREFIX_PROOF.json")
    truth=load(HERE/"SEALED_TRUTH.json")
    names=runtime.b["named"]
    ensure={x:pin(check_pin(names[x])) for x in ROLES}
    model_path=Path(rt["api"].engine.recursive.__file__)
    bound=check_pin(pin(model_path.with_name("bindings.json")))
    code_closure=load(bound)["public_code_pins"]
    for ref in code_closure:
        check_pin(ref)
    frozen=V3/"RELEASE.json"
    checkpoint=load(frozen)["frozen_frame"]
    need(truth["root"]==pin(OUTPUT/"READY.json") and checkpoint["data"]["sha256"]==proof["sealed_source"][0]["sha256"],
         "UNCHANGED_APPROVED_SEALED_INPUTS")
    return dict(revision=REVISION,cache_codec=pin(Path(__file__).resolve()),original_cache=pin(Path(module.__file__)),
        original_recursive=pin(model_path),recursive_dependency_manifest=pin(bound),kernel_members=ensure,
        closure_sha256=digest(code_closure),original_request=pin(V3/"REQUEST.json"),original_release=pin(frozen),
        source_frame=proof["sealed_source"],calendar=rt["req"]["calendar"],prefix_proof=pin(HERE/"PREFIX_PROOF.json"),
        published_truth=pin(HERE/"SEALED_TRUTH.json"),prior_anchor=proof["phase_requests"][0]["day"])


def split_name(name):
    return name[1] if name[0]=="ht" else "STC"


def station_shape(kind,obj,bars):
    if kind in ("HT","MAMA"):
        start,lookback=(37,63) if kind=="HT" else (12,32)
        guard(set(obj)=={"kind","start","lookback","outputs","states"}
                and (obj["kind"],obj["start"],obj["lookback"])==(kind,start,lookback),"HT_TRAJECTORY_SHAPE")
        for name,head in (("states",start),("outputs",lookback)):
            guard(len(obj[name])==bars-head and all(r["ordinal"]==i for i,r in enumerate(obj[name],head)),
                  "HT_EXACT_BAR_ORDINALS")
        return
    base={"lookback","outputs","certificates","first_branches","state"}
    state=obj["state"]
    extras={"failed_output_ordinal","unresolved_range"} if state=="RANGE_BRANCH_UNCERTIFIED" else set()
    guard(state in {"CERTIFIED","RANGE_BRANCH_UNCERTIFIED"} and set(obj)==base|extras and obj["lookback"]==67
          and len(obj["certificates"])==len(obj["outputs"])
          and len(obj["first_branches"])==bars-58,"STC_TRAJECTORY_SHAPE")
    expected_end=bars if not extras else obj["failed_output_ordinal"]
    guard(len(obj["outputs"])==expected_end-67
          and all(cert["input_ordinal"]==i for i,cert in enumerate(obj["certificates"],67)),"STC_EXACT_ORDINALS")
    for val,cert in zip(obj["outputs"],obj["certificates"],strict=True):
        guard(set(val)=={"lo","hi","scale_power2"} and val["scale_power2"]==256 and cert["output"]==val
              and all(type(val[k]) is str and re.fullmatch(r"-?[0-9]{1,100}",val[k]) for k in ("lo","hi"))
              and 0<=int(val["lo"])<=int(val["hi"])<=100*(1<<256),"STC_EXACT_CERTIFIED_BOUND")


def export(pool,stage):
    evidence=stage["records"]
    payload={}
    for (scope,name),(packed,value) in pool.trajectories.items():
        if name[0] not in {"ht","stc"}:
            continue
        label=split_name(name)
        entry=evidence[label]
        guard(scope==pool.scope and label not in payload and len(packed)==8*entry["bars"]
              and sha256(packed).hexdigest()==entry["input_binary64_sha256"]
              and list(name[2])==entry["scope"],"EXACT_NEW_TRAJECTORY_SOURCE")
        if label=="STC":
            # B28 readback uses outputs/certificates/branches and state. The MACD intermediates are never read by Reuse.stc.
            value={k:v for k,v in value.items() if k!="macd"}
            value["outputs"]=[b.record() for b in value["outputs"]]
        station_shape(label,value,entry["bars"])
        payload[label]=dict(scope=list(name[2]),hex_input=packed.hex(),result=value)
    guard(set(payload)==set(KINDS),"EXACT_THREE_FROZEN_TRAJECTORIES")
    return payload


def pack(payload):
    raw=wire(payload)
    guard(0<len(raw)<=EXPANDED_LIMIT,"CACHE_EXPANDED_SIZE")
    data=gzip.compress(raw,compresslevel=1,mtime=0)
    guard(0<len(data)<=LIMIT,"CACHE_PAYLOAD_SIZE")
    return data,len(raw)


def unpack(data,expected):
    guard(0<len(data)<=LIMIT and 0<expected<=EXPANDED_LIMIT,"CACHE_DECLARED_COMPRESSED_AND_EXPANDED_SIZE")
    with gzip.GzipFile(fileobj=BytesIO(data),mode="rb") as stream:
        raw=stream.read(expected+1)
    guard(len(raw)==expected,"CACHE_BOUNDED_DECOMPRESSION")
    return json.loads(raw)


def publish(directory,identity,payload):
    directory.mkdir(exist_ok=True)
    p=directory/"payload.json.gz"
    m=directory/"MANIFEST.json"
    data,expanded=pack(payload)
    want=dict(path=str(p),bytes=len(data),sha256=sha256(data).hexdigest())
    doc=dict(schema=REVISION,authority=identity,payload=want,expanded_bytes=expanded)
    if m.is_file():
        guard(load(m)==doc and pin(p)==want,"CANNOT_OVERWRITE_EXISTING_CACHE")
        return pin(m)
    if p.exists():
        guard(p.resolve()==p and pin(p)==want,"INCOMPLETE_CACHE_REQUIRES_SEPARATE_REBUILD")
    else:
        # Publish the bytes first. Only the manifest marks an owned checkpoint complete.
        durable_link(directory,p,data)
    durable_link(directory,m,wire(doc)+b"\n")
    return pin(m)


def durable_link(directory,target,data):
    temp=directory/(".pending-"+uuid4().hex)
    try:
        with temp.open("xb") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        os.link(temp,target)
        fd=os.open(directory,os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        with suppress(FileNotFoundError):
            temp.unlink()


def restore(manifest_ref,directory,identity,first,next_stage,scoped,pool):
    try:
        m=check_pin(manifest_ref,directory/"MANIFEST.json")
        doc=load(m)
        guard(doc["schema"]==REVISION and doc["authority"]==identity,"CACHE_AUTHORITY_OR_SCOPE")
        path=directory/"payload.json.gz"
        expected=doc["payload"]
        guard(0<expected["bytes"]<=LIMIT and path.stat().st_size==expected["bytes"],"CACHE_FILE_SIZE")
        check_pin(expected,path)
        payload=unpack(path.read_bytes(),doc["expanded_bytes"])
        guard(set(payload)==set(KINDS),"CACHE_EXACT_ROUTE_SET")
        bounds=pool.rt.named("STC_kernel").Bound
        restored={}
        audit=[]
        for label in KINDS:
            found=payload[label]
            old=first["records"][label]
            new=next_stage["records"][label]
            guard(found["scope"]==old["scope"]==new["scope"] and old["seed"]==new["seed"]
                  and old["seed_index"]==new["seed_index"] and new["bars"]<old["bars"],
                  "CACHE_SEQUENCE_SCOPE_OR_BOUNDARY")
            values=bytes.fromhex(found["hex_input"])
            guard(len(values)==8*old["bars"] and sha256(values).hexdigest()==old["input_binary64_sha256"]
                  and sha256(values[:8*new["bars"]]).hexdigest()==new["input_binary64_sha256"],"CACHE_PRICE_BITS_NOT_PREFIX")
            source_key=tuple(found["scope"])
            guard(source_key[:3]==(f"SHARADAR:{N}",scoped.prepared_snapshot,scoped.calendar_id)
                  and source_key[-1]==old["seed_index"],"CACHE_NUMERIC_SCOPE")
            state=found["result"]
            station_shape(label,state,old["bars"])
            if label=="STC":
                name=("stc",(("cycle",10),("fast",23),("slow",50)),source_key)
                state["outputs"]=[bounds(int(row["lo"]),int(row["hi"]),row["scale_power2"]) for row in state["outputs"]]
            else:
                name=("ht",label,source_key)
            restored[scoped,name]=(values,state)
            audit.append(dict(label=label,seed=old["seed"],stored_through=old["terminal_session"],
                              requested_through=new["terminal_session"],stored_bars=old["bars"],requested_bars=new["bars"]))
        return restored,audit
    except (KeyError,TypeError,OSError,ValueError,AttributeError) as error:
        raise InvalidCache(str(error)) from error
