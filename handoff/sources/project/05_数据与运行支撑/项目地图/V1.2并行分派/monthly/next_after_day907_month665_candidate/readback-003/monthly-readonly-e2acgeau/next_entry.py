"""Invoke the previously verified isolated native entry with Wave 8 output ownership."""
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
W7=HERE.parent/"wave7"
sys.path.insert(0,str(HERE.parent/"wave5"))
from check_batch import checked, doc, need

result=doc(checked({"path":str(W7/"RESULT.json"),
                    "sha256":"a7349cd722b31723106e34ee57a300805c27a5c4e4ec09673a558600eabc6eac"}))
ref=result["isolated_entry"]
source=checked(ref).read_text()
block='if __name__=="__main__":\n    main()'
need(source.count(block)==1,"Wave 7 isolated entry dispatch changed")
exec(compile(source.replace(block,""),ref["path"],"exec"),globals())


if __name__=="__main__":
    main()
