import importlib.util
import random
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from sparkhealth.analysis import load_rules  # noqa: E402
from sparkhealth.cli import ingest  # noqa: E402
from sparkhealth.store import RunStore  # noqa: E402


def _generator():
    spec = importlib.util.spec_from_file_location("gen", ROOT / "examples" / "generate_sample_logs.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="session")
def gen():
    return _generator()


@pytest.fixture()
def logs_dir(tmp_path, gen):
    d = tmp_path / "eventlogs"
    gen.main(str(d))
    return d


@pytest.fixture()
def store(tmp_path, logs_dir):
    s = RunStore(tmp_path / "h.db")
    ingest(s, [str(logs_dir)], tmp_path / "metrics.jsonl")
    yield s
    s.close()


@pytest.fixture()
def rules():
    return load_rules()
