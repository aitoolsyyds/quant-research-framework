"""Check the repaired flat windows through each static dispatcher."""
from struct import pack
import sys

from common import *
from run import calc,context,engine


def main():
    edition=sys.argv[1]
    audit(load(HERE/"MANIFEST.json")["calendar"]["path"])
    ctx=context(engine(edition))
    results=[]
    for day in ("2010-12-02","2010-12-03","2010-12-06"):
        rows,_=calc(ctx,day,finite_only=True)
        std,=(row for row in rows if row["source_id"]=="QLIB::STD")
        need(std["status"]=="FINITE" and std["raw"]==0.0,"ACCEPTED_STD5_FLAT_CASE")
        results.append(dict(day=day,keys=len(rows),std_bits=pack(">d",std["raw"]).hex(),
                            row_digest=sha256(b"".join(ctx["codec"].fiscal.line(r) for r in rows)).hexdigest()))
    print(raw(save(HERE/("FLAT_"+edition+".json"),results)).decode())


if __name__=="__main__":
    main()
