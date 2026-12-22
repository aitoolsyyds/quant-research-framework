"""Compare actual Nautilus fills with the native 03 synthetic case in a private book."""

import json
from pathlib import Path
import subprocess

from shadow_cases import execution
from domains.research_integrations.shadow_source import execution_source


def shadow(root, _params, work):
    result = execution()
    script = Path(__file__).with_name("shadow_cases.py")
    native = subprocess.run([str(root / ".venv-qlib/bin/python"), "-I", "-B", str(script),
                             "native-compare", str(work)], input=json.dumps(result),
                            capture_output=True, text=True, timeout=55, cwd=work)
    if native.returncode:
        raise ValueError("NATIVE_03_SHADOW_COMPARISON_FAILED")
    _, _, reference = execution_source()
    return {"case": reference, "execution_eligible": False, "execution": result,
            "native_03_comparison": json.loads(native.stdout)}
