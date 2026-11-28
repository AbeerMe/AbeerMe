"""Spec §33: the classifier package must be physically separate from execution."""
from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FORBIDDEN = ("alpaca", "newswave.execution", "newswave.risk", "newswave.strategy")


def _imports(path: Path):
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                yield a.name
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                yield "." * node.level + (node.module or "")
            elif node.module:
                yield node.module
                for a in node.names:
                    yield f"{node.module}.{a.name}"


def _bad(name: str) -> bool:
    return any(name == f or name.startswith(f + ".") for f in FORBIDDEN)


def test_classifier_does_not_import_execution_paths():
    files = list((ROOT / "newswave" / "classifier").rglob("*.py"))
    assert files
    offenders = [(str(f.relative_to(ROOT)), n) for f in files for n in _imports(f) if _bad(n)]
    assert offenders == []


def test_scanner_detects_violations(tmp_path):
    p = tmp_path / "x.py"
    p.write_text("import alpaca.trading\nfrom newswave.risk import engine\nfrom newswave import strategy\n")
    names = list(_imports(p))
    assert any(_bad(n) for n in names)
    assert _bad("newswave.strategy.foo") and not _bad("newswave.strategy_x")
