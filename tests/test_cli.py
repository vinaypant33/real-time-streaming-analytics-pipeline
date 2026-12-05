import pytest

from rtsa.__main__ import main


def test_run_and_windows(tmp_path, capsys):
    db = str(tmp_path / "m.db")
    main(["run", "--events", "3000", "--db", db, "--show", "3"])
    out = capsys.readouterr().out
    assert "processed 3,000 events" in out and "aggregate-metrics" in out
    main(["windows", "--db", db, "--show", "2"])
    lines = capsys.readouterr().out.strip().splitlines()
    assert lines[0].split()[0] == "window" and len(lines) == 3


def test_run_with_outage_prints_alerts(capsys):
    main(["run", "--events", "30000", "--seed", "11", "--outage", "300:360", "--show", "0"])
    assert "ALERT" in capsys.readouterr().out


def test_windows_on_missing_db(tmp_path):
    with pytest.raises(SystemExit):
        main(["windows", "--db", str(tmp_path / "missing.db")])
