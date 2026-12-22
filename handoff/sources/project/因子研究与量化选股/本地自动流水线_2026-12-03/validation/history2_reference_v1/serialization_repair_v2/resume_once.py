"""Execute the serializer correction only after exact additional-read authorization."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

from repair import HERE,OLD,bootstrap,pin,need

CTL=OLD.parents[2]/'中控/新中控接手_2026-12-01'
MISSING_SCOPE='NEW_CONTROLLER_AUTHORIZATION_FOR_SHARED_SECOND_OPEN'


def main():
    need(len(sys.argv)==3,MISSING_SCOPE)
    p=Path(sys.argv[1])
    need(p.is_absolute() and p.resolve()==p and p.parent==CTL,MISSING_SCOPE)
    raw=p.read_bytes()
    need(len(raw)<32<<10 and sha256(raw).hexdigest()==sys.argv[2],MISSING_SCOPE)
    source,first=bootstrap()
    expected=dict(status='APPROVED_HISTORY2_SERIALIZER_ONLY_RETRY_ONCE',
         candidate=pin(HERE/'RETRY_CANDIDATE_READY.json'),launcher=pin(Path(__file__).resolve()),
         original_sample=first['plan'],previous_attempt=pin(HERE/'first_attempt_receipt.json'),
         additional_shared_bytes=29746379,additional_shared_members=711,
         project_output=str(source.OUT),effects=False)
    need(json.loads(raw)==expected and not source.OUT.exists(),MISSING_SCOPE)
    need(all(os.environ.get(k)=='2' for k in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS',
                    'MKL_NUM_THREADS','NUMEXPR_NUM_THREADS','VECLIB_MAXIMUM_THREADS')),'THREADS_TWO')
    source.main(Path(first['plan']['path']))


if __name__=='__main__':
    main()
