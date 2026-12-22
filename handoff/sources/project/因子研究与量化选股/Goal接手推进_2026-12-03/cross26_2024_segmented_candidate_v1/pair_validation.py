from pathlib import Path
import sys,json
from binding import doc,need,validate
if __name__=='__main__':
 need(len(sys.argv)==3,'EXPLICIT_PLANREF_AND_TARGET');ref=json.loads(Path(sys.argv[1]).read_text());print(json.dumps(validate(doc(ref),Path(sys.argv[2]).absolute(),ref,sys.orig_argv),ensure_ascii=False))
