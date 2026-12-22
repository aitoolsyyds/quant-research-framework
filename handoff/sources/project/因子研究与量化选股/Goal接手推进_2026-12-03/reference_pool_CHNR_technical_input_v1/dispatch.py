"""Explicit own-file phases; factor production has no dispatch entry."""
from source_controls import *
def module_for(phase):
 names={'test':'input_tests.py','prepare':'prepare_inputs.py','check':'check_inputs.py'};assert phase in names
 m=load(pin(H/names[phase]),'_chnr_input_own_'+phase);assert Path(m.__file__).resolve()==H/names[phase]and Path(m.main.__code__.co_filename).resolve()==H/names[phase];return m
if __name__=='__main__':
 assert len(sys.argv)==3 and sys.argv[2]==TASK
 module_for(sys.argv[1]).main()
