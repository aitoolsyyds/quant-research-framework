"""Independent final-state truth table, only frozen independent input rows."""
def final_expected(own,unknown):
 # A marginal known-null makes either final extreme-pair impossible.
 table={'SOURCE_NULL':('SOURCE_NULL','OWN_REQUIRED_STRICT_INDEX_KNOWN_INVALID'),
        'HELD':('HELD','OWN_REQUIRED_STRICT_INDEX_EVIDENCE_UNKNOWN')}
 if own in table:return table[own]
 assert own=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH'
 if unknown==0:raise RuntimeError('FROZEN_MOMREV_NUMERICAL_AND_REFERENCE_BRANCH_REQUIRED')
 return 'HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION'
