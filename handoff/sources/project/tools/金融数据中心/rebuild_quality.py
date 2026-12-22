"""Run one step of the scoped A09 test under the external launcher and offline sandbox."""
import argparse
from offline_rebuild import launch
STEPS={'pack':('offline_quality_pack.py',False),'restore':('offline_quality_restore.py',True),'verify':('offline_quality_check.py',False)}
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('step',choices=STEPS)
    launch(*STEPS[parser.parse_args().step])
