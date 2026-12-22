"""Retrieve only the frozen isolated and read-only audits under the external volume launcher."""
import argparse
from offline_rebuild import launch
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('action',choices=['compare','verify'])
    if p.parse_args().action=='compare':launch('offline_delta_cross.py',True)
    else:launch('offline_delta_cross_check.py',False)
