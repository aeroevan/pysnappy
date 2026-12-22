"""Keep the hand-written .pyi stubs in step with the compiled modules."""
import ast
import importlib
import inspect
from pathlib import Path

import pytest

import pysnappy

PACKAGE_DIR = Path(pysnappy.__file__).parent


def _signature(func):
    """[(parameter name, default)] for a stub function definition."""
    args = func.args
    params = [a.arg for a in args.posonlyargs + args.args]
    defaults = [ast.literal_eval(d) for d in args.defaults]
    missing = [inspect.Parameter.empty] * (len(params) - len(defaults))
    return list(zip(params, missing + defaults))


def _stub_functions(module):
    tree = ast.parse((PACKAGE_DIR / f"{module}.pyi").read_text())
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            yield node.name, _signature(node)
        elif isinstance(node, ast.ClassDef) and not node.name.startswith("_"):
            for item in node.body:
                # Cython does not expose a signature for __cinit__.
                if isinstance(item, ast.FunctionDef) and item.name != "__new__":
                    yield f"{node.name}.{item.name}", _signature(item)


def _runtime_functions(module):
    mod = importlib.import_module(f"pysnappy.{module}")
    for name, obj in vars(mod).items():
        if name.startswith("_") or getattr(obj, "__module__", None) != mod.__name__:
            continue
        if inspect.isclass(obj):
            members = [(f"{name}.{k}", v) for k, v in vars(obj).items()
                       if not k.startswith("_")]
        else:
            members = [(name, obj)]
        for qualname, func in members:
            params = inspect.signature(func).parameters.values()
            yield qualname, [(p.name, p.default) for p in params]


@pytest.mark.parametrize("module", ["core", "crc32c", "framing"])
def test_stub_matches_module(module):
    assert dict(_stub_functions(module)) == dict(_runtime_functions(module))


def test_py_typed_marker():
    assert (PACKAGE_DIR / "py.typed").is_file()
