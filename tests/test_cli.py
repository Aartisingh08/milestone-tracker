from __future__ import annotations

from typer.testing import CliRunner

from conftest import squash
from milestone_tracker import __version__
from milestone_tracker.cli import app
from milestone_tracker.db import connect
from milestone_tracker.generate import GeneratorConfig, generate

runner = CliRunner()


def run(*args: str):
    result = runner.invoke(app, list(args))
    return result, squash(result.output)


def test_version_and_help():
    result, text = run("--version")
    assert result.exit_code == 0 and text == f"milestone-tracker {__version__}"
    _, helptext = run("--help")
    for command in ("generate", "load", "snapshot", "aging", "breaches", "explain"):
        assert command in helptext


def test_generate_load_and_report_end_to_end(tmp_path):
    data, db = str(tmp_path / "data"), str(tmp_path / "t.duckdb")
    result, text = run("generate", "--out", data, "--loans", "90", "--batches", "6", "--seed", "5")
    assert result.exit_code == 0
    config = GeneratorConfig.scaled(90, seed=5, n_batches=6)
    expected = generate(config)
    assert f"Wrote 90 loans and {len(expected.events)} events in 6 batches" in text

    result, text = run("load", "--db", db, "--data", data, "--batches", "4")
    assert result.exit_code == 0
    assert "batch_04.parquet" in text and "batch_05.parquet" not in text
    assert "2 batches not loaded yet" in text

    result, text = run("load", "--db", db, "--data", data)
    assert "batch_05.parquet" in text and "batch_01.parquet" not in text
    assert "0 batches not loaded yet" in text

    result, text = run("breaches", "--db", db, "--limit", "0")
    assert f"{config.n_breaches} loans breached the disclosure SLA" in text
    for loan_id in expected.planted.breach_loan_ids:
        assert loan_id in text

    result, text = run("snapshot", "--db", db)
    assert "current snapshot, reference date" in text
    assert f"Quarantined event_ids ({config.n_conflicts}):" in text
    for event_id in expected.planted.conflict_event_ids:
        assert event_id in text

    result, text = run("snapshot", "--db", db, "--as-known-at", "2026-07-15")
    assert "snapshot as known at 2026-07-15" in text

    result, text = run("aging", "--db", db, "--month", "2026-07")
    assert result.exit_code == 0
    assert "Business days in stage, stages entered in 2026-07" in text
    assert "Application to funding, business days" in text

    loan = (
        expected.planted.reversed_loan_ids[0] if expected.planted.reversed_loan_ids else "L000001"
    )
    result, text = run("explain", "--db", db, "--loan", loan)
    assert result.exit_code == 0 and f"Loan {loan}" in text and "Fold result" in text


def test_rebuild_flag_gives_the_same_snapshot(tmp_path):
    data = str(tmp_path / "data")
    run("generate", "--out", data, "--loans", "40", "--batches", "3")
    outputs = []
    for name, flags in (("a", []), ("b", ["--rebuild"])):
        db = str(tmp_path / f"{name}.duckdb")
        run("load", "--db", db, "--data", data, *flags)
        outputs.append(run("snapshot", "--db", db)[1])
    assert outputs[0] == outputs[1]


def test_bad_inputs_exit_nonzero(tmp_path):
    db = str(tmp_path / "e.duckdb")
    result, text = run("load", "--db", db, "--data", str(tmp_path / "missing"))
    assert result.exit_code == 2 and "no such directory" in text
    result, text = run("aging", "--db", db, "--month", "August")
    assert result.exit_code == 2 and "2026-08" in text
    connect(db).close()
    result, text = run("explain", "--db", db, "--loan", "L999999")
    assert result.exit_code == 1 and "no events for loan L999999" in text


def test_read_commands_fail_on_a_missing_database_and_create_nothing(tmp_path):
    db = tmp_path / "typo.duckdb"
    for args in (
        ("breaches", "--db", str(db)),
        ("snapshot", "--db", str(db)),
        ("aging", "--db", str(db), "--month", "2026-08"),
        ("explain", "--db", str(db), "--loan", "L000001"),
    ):
        result, text = run(*args)
        assert result.exit_code == 2, args
        assert "no such database file" in text
    assert not db.exists()


def test_session_closes_the_connection_when_a_command_fails(tmp_path):
    import duckdb
    import pytest

    from milestone_tracker.cli import _session
    from milestone_tracker.db import connect

    db = tmp_path / "t.duckdb"
    connect(db).close()
    with pytest.raises(RuntimeError), _session(db) as con:
        raise RuntimeError("boom")
    with pytest.raises(duckdb.ConnectionException):
        con.execute("SELECT 1")
