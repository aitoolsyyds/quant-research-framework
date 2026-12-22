from pathlib import Path
import sys,json
HERE=Path(__file__).resolve().parent
if __name__=='__main__':
 assert sys.argv[1:]==['check','technical44.full_structure_original56']
 from check import check_all
 result=check_all()
 with (HERE/'RESULT.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps(result,ensure_ascii=False))
