import ast
import importlib
from pathlib import Path


PUBLIC_DIR = Path(__file__).parents[3] / "agent" / "core_client_public"


def test_public_package_import_is_side_effect_free_and_runtime_neutral():
    module = importlib.import_module("agent.core_client_public")
    assert module.CONTRACT_VERSION == "1"
    assert "agent.core_runtime.repository" not in __import__("sys").modules


def test_public_modules_do_not_import_runtime_database_or_transport_layers():
    forbidden = ("agent.core_runtime", "sqlite3", "requests", "httpx", "aiohttp", "fastapi")
    for path in PUBLIC_DIR.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            else:
                continue
            assert not any(name == item or name.startswith(item + ".") for name in names for item in forbidden), (path, names)


def test_internal_binding_does_not_leak_from_public_exports():
    public = importlib.import_module("agent.core_client_public")
    assert "CoreClientBindingV1" not in public.__all__
