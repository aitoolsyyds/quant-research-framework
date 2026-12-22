"""Seal the prepared packet, its censor evidence and exact public handoff, without math."""
from collections import Counter
from datetime import date
from hashlib import sha256
import gzip
import json
import os

from parquet_scope import HERE, MIB, doc, publish, require, resource, receive
from prepare import mdigest
from supply import PreparedMonth, clock


def main():
    _,scope,first,io=receive()
    caps=scope["ceilings"]
    ready_pin,ready=doc(HERE/"PREPARED_INPUT_READY.json")
    _,control=doc(HERE/"selected_month_controls.json",2*MIB)
    ledger_pin=mdigest(HERE/"native_read_ledger.json")
    require(ledger_pin==ready["ledger"],"SOURCE_LEDGER_DRIFT")
    packet=HERE/"monthly_201001_prepared.json"
    require(packet.stat().st_size<=96*MIB,"OWNED_PLAIN_PACKET_CAP")
    plain_digest=sha256()
    encoded=HERE/"monthly_201001_prepared.json.gz"
    pending=HERE/"ready_packet.gzip.incomplete"
    total=0
    with packet.open("rb") as source, pending.open("xb") as target:
        with gzip.GzipFile(filename="",mode="wb",fileobj=target,mtime=0,compresslevel=5) as z:
            for block in iter(lambda:source.read(MIB),b""):
                total+=len(block);plain_digest.update(block);z.write(block)
        target.flush();os.fsync(target.fileno())
    require(total==ready["prepared_input"]["bytes"] and plain_digest.hexdigest()==ready["prepared_input"]["sha256"]
            and pending.stat().st_size<=64*MIB,"OWNED_PACKET_GZIP_SIZE_AND_PLAIN_PIN")
    os.link(pending,encoded);pending.unlink()
    gz_pin=mdigest(encoded)
    with gzip.open(encoded,"rb") as source:
        decoded=source.read(128*MIB+1)
    require(len(decoded)==total and sha256(decoded).hexdigest()==plain_digest.hexdigest(),"GZIP_PACKET_ROUNDTRIP")
    p=json.loads(decoded)
    del decoded
    view=PreparedMonth(p)
    states=Counter((x["field"]+":"+x["state"]) for x in p["cells"])
    require(len(view.roster)==len(view.output_ids)==len(view.counts)==2595 and len(view.cells)==96015
            and dict(states)==ready["source_cell_status"],"EXACT_PREPARED_PACKET_CENSUS")
    vol_leaves=sum(len(x["leaves"]) for x in p["cells"] if x["field"]=="monthly_volume")
    zero_vol=sum(x["field"]=="monthly_volume" and x["state"]=="VALID" and x["value"]==0 for x in p["cells"])
    req_count_source=first["v16_window"]["upper_first_observation_candidate"]
    coverage=[]
    for native,count in view.counts.items():
        origin=control["earliest"][native.split(":")[1]]
        opening=date.fromisoformat(origin) if origin else None
        expected_upper=max(0,(2010-opening.year)*12 + 2-opening.month) if origin else None
        require(count["upper"]==expected_upper and count["month"]=="201001" and
                count["locator"].startswith(req_count_source["sha256"]) and clock(count["model_at"])<=view.signal,
                "TARGET_MONTH_OBSERVED_COUNT_UPPER_AND_CLOCK")
        coverage.append(dict(native=native, observed_first_source_date=origin, lower=count["lower"],upper=count["upper"],
                             lower_evidence_model_at=count["model_at"], upper_applies_to="201001",
                             upper_modeled_as_of=view.schedule["signal_model_at"],locator=count["locator"],
                             upper_origin_locator=f"{req_count_source['sha256']}:native:{native.split(':')[1]}"))
    count_pin=publish(HERE/"observed_bound_evidence.json",dict(
        source_index=req_count_source,upper_rule="calendar span inclusive from vendor first source date through target 201001",
        lower_rule="V16 maximum cumulative observed months with eligible clock and consistent vendor censor bit; earlier known lower bound reused where valid",
        lower_24=sum(x["lower"]>=24 for x in coverage),
        upper_below_24=sum(x["upper"] is not None and x["upper"]<24 for x in coverage),
        unresolved_count=sum(x["lower"]<24 and (x["upper"] is None or x["upper"]>=24) for x in coverage),
        period="201001",actual_ipo_date_inferred=False,records=coverage))
    resource(caps,io)
    seal=publish(HERE/"B_SHARED_INPUT_READY.json",dict(
        status="MOM2_JAN2010_REAL_SHARED_PACKET_READY_FOR_INDEPENDENT_EXPECTATIONS",
        source_packet=gz_pin,decoded_bytes=total,decoded_sha256=plain_digest.hexdigest(),
        preparation_ready=ready_pin,reads=ledger_pin,observed_month_bounds=count_pin,
        full_reference={"count":2595,"hash":first["reference"]["native_ids_sha256"],
                        "locator":first["reference"]["locator"],"conditional_unknown_excluded":210},
        output={"count":2595,"hash":first["output"]["native_ids_sha256"],"locator":first["output"]["locator"]},
        key_count=5190, source_cells=96015,vol_daily_locators=vol_leaves,valid_zero_volume_months=zero_vol,
        cutoff=view.schedule["signal_model_at"],actual_published_at=None,source_factor_calls=0,effect_stage_started=False,
        independently_reloaded_gzip=True,peak_rss=io.rss(),pid=os.getpid(),
        exact_read_budget_sha256=ready["exact_read_budget_sha256"]))
    print(json.dumps(dict(ready=seal,encoded=gz_pin,plain_bytes=total,vol_daily_locators=vol_leaves,
        bounds=count_pin,peak_rss=io.rss(),pid=os.getpid()),ensure_ascii=False))


if __name__=="__main__":
    main()
