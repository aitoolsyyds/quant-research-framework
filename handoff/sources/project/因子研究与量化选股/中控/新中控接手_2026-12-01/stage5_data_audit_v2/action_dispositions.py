"""Typed action-use annotations. No share/cash normalization or wealth calculation."""
IDENTITY = {
    'namechangefrom','namechangeto','tickerchangefrom','tickerchangeto',
    'sicchangefrom','sicchangeto','exchangefrom','exchangeto','listed','initiated','relation',
}
BUYER_RELATION = {'acquisitionof','mergerfrom'}
TERMINAL = {'acquisitionby','mergerto','bankruptcyliquidation','regulatorydelisting',
            'voluntarydelisting','delisted'}
UNIT_EVIDENCE = {'split','adrratiosplit'}
TRANSITION = {'spacmerger','spacunitseparation'}

def classify(action, native_unit, allowed_route, official_unit, dictionary):
    """A source-type clearance is not an event, security, or holding-window clearance."""
    definition = dictionary.get(action)
    signature = ('source_unit_mode','allowed_route','official_unittype')
    actual = (native_unit, allowed_route, official_unit)
    if definition is None or actual != tuple(definition[k] for k in signature):
        return ('UNRECOGNIZED_OR_CONTRACT_MISMATCH', False, 'BLOCK_REVIEW', 'UNKNOWN')
    if action in IDENTITY:
        return ('IDENTITY_METADATA', True, 'NO_DISTRIBUTION_FROM_THIS_ROW', 'NONE_FROM_THIS_ROW')
    if action in BUYER_RELATION:
        return ('BUYER_RELATIONSHIP_METADATA', True, 'NO_DISTRIBUTION_FROM_THIS_ROW', 'REVIEW_OTHER_ACTIONS_IN_INTERVAL')
    if action in TERMINAL:
        return ('TERMINAL_OR_TARGET_METADATA', True, 'NO_DISTRIBUTION_FROM_THIS_ROW', 'TERMINAL_RIGHTS_AND_FIXED_EXIT_REQUIRED')
    if action in UNIT_EVIDENCE:
        return ('SHARE_BASIS_EVIDENCE', True, 'NO_CASH_FROM_THIS_ROW_NO_SECOND_SPLIT', 'VERIFY_PRICE_AND_SHARE_BASIS')
    if action in TRANSITION:
        return ('SECURITY_TRANSITION_METADATA', True, 'NO_DISTRIBUTION_FROM_THIS_ROW', 'VERIFY_SECURITY_RIGHTS_CONTINUITY')
    if action == 'dividend':
        return ('SNAPSHOT_ADJUSTED_CASH_DIVIDEND', False, 'CASH_COMPONENT_VALUE_REVIEW', 'CHECK_SNAPSHOT_AND_EX_DATE')
    return ('ECONOMIC_RIGHT_COMPONENT_OR_TERMS_REVIEW', False, 'BLOCK_UNTIL_COMPONENT_UNIT_AND_TERMS_REVIEW', 'CHECK_ALL_RIGHTS_AND_FIXED_EXIT')
