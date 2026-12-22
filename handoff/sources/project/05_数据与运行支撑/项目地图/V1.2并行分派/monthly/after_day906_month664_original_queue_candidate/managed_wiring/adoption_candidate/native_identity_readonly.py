"""Use the accepted clean original process-identity reader in a fresh interpreter."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import bind

bind(globals(), "native_identity_readonly.py")
