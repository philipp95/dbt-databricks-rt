import os
import socket

from rtlocal import paths, services


def own_start():
    return services._stat(os.getpid())[19]


def test_stat_own_process():
    stat = services._stat(os.getpid())
    assert isinstance(stat, list)
    assert len(stat[0]) == 1
    assert stat[19].isdigit()


def test_stat_missing_process():
    assert services._stat(2**22 + 12345) is None


def test_pid_of(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "PIDS", tmp_path)
    assert services.pid_of("x") is None
    (tmp_path / "x.pid").write_text(f"{os.getpid()} {own_start()}")
    assert services.pid_of("x") == os.getpid()
    assert services.is_running("x")


def test_pid_of_wrong_start_time(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "PIDS", tmp_path)
    (tmp_path / "x.pid").write_text(f"{os.getpid()} 1")
    assert services.pid_of("x") is None


def test_pid_of_garbage(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "PIDS", tmp_path)
    (tmp_path / "x.pid").write_text("garbage")
    assert services.pid_of("x") is None


def test_port_open_false():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    assert services.port_open("127.0.0.1", port) is False


def test_port_open_true():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen()
        assert services.port_open("127.0.0.1", s.getsockname()[1]) is True
