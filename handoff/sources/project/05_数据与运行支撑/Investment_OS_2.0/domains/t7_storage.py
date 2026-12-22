"""Legacy writers require verified storage even when imported directly."""
from domains.control.storage import ENTRY, PORTAL, PROJECT, guard, verify_storage
from domains.data_support.storage import verified_portal_state

STATE = verified_portal_state()
