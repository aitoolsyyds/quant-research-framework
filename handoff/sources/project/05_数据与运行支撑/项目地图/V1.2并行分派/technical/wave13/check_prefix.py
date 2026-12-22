"""Capture original B28 requests immediately before the three native blocks."""
from shared import *


def main():
    control=read(HERE/"CONTROL.json")
    run,support,_=setup()
    audit(control["calendar"]["path"])
    runtime=run.context(run.engine("baseline"))
    stages={}
    first=None
    for off in OFFSETS:
        day=runtime["days"][off+3]
        records,bits=support.native_inputs(runtime,day)
        if first is None:
            first=bits
        need(all(first[k].startswith(b) for k,b in bits.items()),"ADJACENT_BLOCKS_EXACT_PREFIX")
        stages[str(off)]=dict(day=day,records=records)
    old=read(W12/"PREFIX_PROOF.json")["phase_requests"][0]
    need(stages["248"]["records"]==old["records"],"OLDER_PERSISTED_ANCHOR_IS_EXACTLY_SAME")
    print(wire(write(HERE/"BLOCK_PREFIXES.json",dict(stages=stages,original_source_opened=False,
                  kernel_builds=0,control=pin(HERE/"CONTROL.json")))).decode())


if __name__=="__main__":
    main()
