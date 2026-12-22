"""Independent-sampling input reader. Touches only the new shared output carrier."""
from bisect import bisect_left
from datetime import date, datetime
from hashlib import sha256
import gzip
import io
import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ROOT=Path(__file__).resolve().parent/"shared"
ORD="parquet_physical_ordinal"


def read_owned(pin):
    p=Path(pin["path"])
    if p.resolve()!=p or not p.is_relative_to(ROOT):
        raise ValueError("exact owned shared member")
    with p.open("rb") as stream:
        raw=stream.read(pin["bytes"]+1)
    if len(raw)!=pin["bytes"] or sha256(raw).hexdigest()!=pin["sha256"]:
        raise ValueError("owned member changed")
    return raw


class Shared:
    def __init__(self):
        self.ready=json.loads((ROOT/"READY.json").read_bytes())
        self.manifest=json.loads(read_owned(self.ready["manifest"]))
        self.members=self.manifest["members"]
        self.index=json.loads(read_owned(self.ready["part_index"]))["parts"]
        self.nodes=json.loads(read_owned(self.ready["node_index"]))
        self._ranges=sorted((x["ordinal_range"][0],x["ordinal_range"][1],k) for k,x in self.index.items())
        self._highs=[r[1] for r in self._ranges]

    def roster(self):
        with np.load(io.BytesIO(read_owned(self.members["nodes.npz"])),allow_pickle=False) as x:
            return {k:x[k] for k in x.files}

    def reference_evidence(self):
        return json.loads(gzip.decompress(read_owned(self.members["reference_evidence.json.gz"])))

    def part(self,part_id):
        files=self.index[part_id]["files"]
        evidence=json.loads(gzip.decompress(read_owned(files["binding"])))
        arrays={r:pq.read_table(pa.BufferReader(read_owned(files[r])),use_threads=False)
                for r in ("facts","quality","keys")}
        return evidence,arrays

    def locate(self,ordinal):
        if type(ordinal) is not int or ordinal<0:
            raise ValueError("int64 nonnegative physical ordinal")
        i=bisect_left(self._highs,ordinal)
        if i==len(self._ranges) or self._ranges[i][0]>ordinal:
            return None
        key=self._ranges[i][2]
        evidence,arrays=self.part(key)
        axis=arrays["facts"][ORD].to_pylist()
        j=bisect_left(axis,ordinal)
        if j==len(axis) or axis[j]!=ordinal:
            return None    # This does not imply source absence.
        if any(arrays[r][ORD][j].as_py()!=ordinal for r in ("quality","keys")):
            raise ValueError("misaligned shared ordinal")
        return dict(part=key,row=j,physical=evidence["physical_evidence"][j],
                    candidates=[r for r in evidence["candidates"] if r["ordinal"]==ordinal],
                    data={r:t.slice(j,1).to_pylist()[0] for r,t in arrays.items()})

    def candidate_refs(self,natives,node):
        """One sidecar pass for native samples at a registered own-history node.

        The returned claims still require the D87 selector, including notice
        checks. Absence from this lookup is not a source-null proof.
        """
        natives=set(natives)
        known={f"SHARADAR:{int(n)}" for n in self.roster()["native"]}
        if not natives or not natives<=known:
            raise ValueError("unknown requested native")
        declared=self.nodes["nodes"][node]
        cutoff=datetime.fromisoformat(declared["node"]["asof_at"])
        out={n:{"clocked_candidates":[],"unresolved_candidates":[],"cross_native_diagnostics":[],
                "absence_proof":None,"node":node,"cutoff":cutoff.isoformat(),
                "necessary_fields":declared["necessary_numeric_fields"]} for n in sorted(natives)}
        def possibly_visible(row):
            clock=row["model_available_at"]
            filing=row["filing"]
            if clock is not None:
                return datetime.fromisoformat(clock)<=cutoff
            return filing is None or date.fromisoformat(filing)<=cutoff.date()
        for p,data in self.index.items():
            refs=json.loads(gzip.decompress(read_owned(data["files"]["binding"])))
            for r in refs["candidates"]:
                if r["native"] in out and possibly_visible(r):
                    lane="clocked_candidates" if r["model_available_at"] else "unresolved_candidates"
                    out[r["native"]][lane].append(dict(r,part=p))
            for r in refs["diagnostic_only_or_unscoped"]:
                sid=r["candidate_native"]
                if sid in out and possibly_visible(r):
                    lane="cross_native_diagnostics" if r["decoded_native"] not in (None,sid) else "unresolved_candidates"
                    out[sid][lane].append(dict(r,part=p))
        return out
