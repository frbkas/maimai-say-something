"""Test helpers: load the plugin modules without installing them as a package."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]


def load(name: str, filename: str, *, package: bool = False) -> Any:
    """Import a plugin module by path, reusing it across tests."""
    cached = sys.modules.get(name)
    if cached is not None:
        return cached
    locations = [str(ROOT)] if package else None
    spec = importlib.util.spec_from_file_location(name, ROOT / filename, submodule_search_locations=locations)
    if spec is None or spec.loader is None:  # pragma: no cover - 文件缺失时才会发生
        raise ImportError(f"无法加载 {filename}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    return module


def feeds() -> Any:
    return load("say_something_feeds", "feeds.py")


def plugin_module() -> Any:
    return load("say_something_under_test", "plugin.py", package=True)
