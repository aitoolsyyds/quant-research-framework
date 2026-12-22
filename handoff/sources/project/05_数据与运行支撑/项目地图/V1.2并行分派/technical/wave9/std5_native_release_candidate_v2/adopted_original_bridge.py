"""Read the incumbent engine using its original gate and model closure."""
from pathlib import Path
import sys
from common import OLD, ENGINE, PIPE, pin

def original_model():
    from annual_lane import PRODUCER
    base=PRODUCER.frozen_base()
    request=dict(mode="prepared_real",code={"batch":pin(base.BASE),"codec":pin(base.CODEC)})
    batch,_,runtime,_=base.runtime(request)
    return dict(component=pin(Path(runtime[2].engine.finite.__file__)),batch=pin(Path(batch.__file__)))
