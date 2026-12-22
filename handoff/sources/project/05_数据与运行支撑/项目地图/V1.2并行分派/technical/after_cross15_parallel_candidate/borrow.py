"""Reuse the exact approved dual native source in a new owner directory."""
import ast
from hashlib import sha256
from pathlib import Path


HERE = Path(__file__).resolve().parent
PRIOR = HERE.with_name("parallel_native_candidate")
PINNED = {
    "launch.py": "83ef4983945273c9d7b326b98353b6700faf118e1b9a67820a6c00ea8d9560bc",
    "prepare.py": "b1d5254f285855c2936a32d701df469d8871739809b11d3682c50e34aa671fd9",
    "run.py": "95ddba12b1d2c53e2fb69e3ba77344d50575c2e130099b5f102f0661ea32cba1",
    "supplement.py": "fc594291a0ffcb4dc980f47592fedd9d70d0cf90b7d047b18b6a51020368d7fd",
    "stage_gate_candidate/after_fiscal_candidate/follow_fiscal.py":
        "8f8bc3fd68ad4ed35bf72b8a0dec5745aced121a6070d8e571a41400f4532f9b",
    "stage_gate_candidate/after_fiscal_candidate/follow_supplement.py":
        "daba54287b04450d82e649edfde44910f43cc69661a2b6d1d9d2d340e079412f",
}


def source(name):
    path = PRIOR / name
    data = path.read_bytes()
    if sha256(data).hexdigest() != PINNED[name] or path.resolve() != path:
        raise ValueError("ORIGINAL_DUAL_NATIVE_SOURCE_DRIFT:" + name)
    return path, data.decode()


def rebind(name, namespace):
    path, text = source(name)
    text = text.replace('if __name__ == "__main__":', 'if False:')
    exec(compile(text, str(path), "exec"), namespace)


def functions(name, names, namespace):
    path, text = source(name)
    original = ast.parse(text)
    definitions = {node.name: node for node in original.body if isinstance(node, ast.FunctionDef)}
    wanted = ast.Module(body=[definitions[name] for name in names], type_ignores=[])
    exec(compile(wanted, str(path), "exec"), namespace)
