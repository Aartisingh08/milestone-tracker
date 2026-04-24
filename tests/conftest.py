from __future__ import annotations

import re

import pytest

from milestone_tracker.db import connect
from milestone_tracker.generate import GeneratedData, GeneratorConfig, generate, write_dataset
from milestone_tracker.loader import load_directory

_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def squash(text: str) -> str:
    """Strip ANSI codes and collapse whitespace, for CLI assertions."""
    return " ".join(_ANSI.sub("", text).split())


@pytest.fixture(scope="session")
def full_data() -> GeneratedData:
    return generate()


@pytest.fixture(scope="session")
def full_dir(tmp_path_factory, full_data):
    out = tmp_path_factory.mktemp("full")
    write_dataset(full_data, out)
    return out


@pytest.fixture(scope="session")
def full_con(full_dir):
    con = connect()
    load_directory(con, full_dir)
    yield con
    con.close()


@pytest.fixture(scope="session")
def small_data() -> GeneratedData:
    return generate(GeneratorConfig.scaled(50, seed=7, n_batches=5))


@pytest.fixture()
def con():
    connection = connect()
    yield connection
    connection.close()
