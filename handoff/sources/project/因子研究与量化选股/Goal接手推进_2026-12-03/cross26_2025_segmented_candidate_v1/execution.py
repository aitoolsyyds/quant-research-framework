from pathlib import Path
import sys,json
from binding import doc,pin,need,segment,collect
if __name__=='__main__':
 need(len(sys.argv)==4 and sys.argv[1]in ['segment','collect'],'ONLY_EXPLICIT_SEGMENT_OR_COLLECT')
 ref=json.loads(Path(sys.argv[2]).read_text());p=doc(ref);target=Path(sys.argv[3]).absolute();r=segment(p,target,ref,sys.orig_argv)if sys.argv[1]=='segment'else collect(p,target);print(json.dumps(r,ensure_ascii=False))
