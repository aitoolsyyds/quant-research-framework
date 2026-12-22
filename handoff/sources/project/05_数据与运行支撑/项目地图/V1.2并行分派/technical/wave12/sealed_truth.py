"""Read the two chosen endpoints from the already accepted native compact output."""
from collections import Counter
from support import *


def main():
    rt=runtime(committed=True)
    top=OUTPUT/"READY.json"
    root=load(top)
    folder=OUTPUT/str(N)
    row=load(check_pin(root["natives"][0],folder/"READY.json"))
    need(row["keys"]==79632 and len(row["blocks"])==63,"SEALED_NATIVE_63_BLOCKS")
    cube=rt["codec"]
    lane=rt["lane"]
    coords=pin(folder/"coordinate_window.parquet")
    window=cube.Window(cube.table_from_pin(coords,"window",16<<20))
    book=lane.Book(cube)
    wanted=set(phase_dates(rt)[:2])
    outcomes={d:[] for d in wanted}
    refs=[]
    for ref in row["blocks"][:13]:
        path=check_pin(ref)
        need(path.parent.parent==folder,"EXACT_COMMIT_SCOPE")
        cm=load(path)
        need(cm["binding"]==root["binding"] and cm["window"]==coords,"SEALED_NATIVE_COORDINATE")
        def visit(r):
            day=r["period_id"]
            if day in wanted:
                outcomes[day].append(r)
        lane.read_committed(cube,cm,path.parent,book,window,absorb=True,visit=visit if wanted.intersection(cm["dates"]) else None)
        refs.append(ref)
    evidence={}
    for day,rows in outcomes.items():
        need(len(rows)==316 and len({tuple(r[k] for k in lane.KEY) for r in rows})==316,"EXACT_NATIVE_ENDPOINT")
        rows.sort(key=lambda item:tuple(item[k] for k in lane.KEY))
        evidence[day]=dict(wire_sha256=sha256(b"".join(cube.fiscal.line(r) for r in rows)).hexdigest(),
            states=dict(Counter(r["status"] for r in rows)),keys=316,
            target_route_pins={src:sorted(digest(r) for r in rows if r["source_id"]==src) for src in SOURCES.values()})
    independent=load(W11/"ATTRIBUTION.json")
    need(evidence[independent["endpoint"]]["wire_sha256"]==independent["wire_digest"],"ORIGINAL_INDEPENDENT_COLD_TRUTH")
    print(wire(save(HERE/"SEALED_TRUTH.json",dict(root=pin(top),commits=refs,coordinates=coords,
                 endpoints=evidence,new_price_formula_calls=0))).decode())


if __name__=="__main__":
    main()
