from pathlib import Path
import sys
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'other6_full_history_preparation_v1';sys.path.insert(0,str(PREP))
import prepare_special_buckets_v1 as prepare_job
phase,task=sys.argv[1:];assert phase=='prepare';prepare_job.main(task)
