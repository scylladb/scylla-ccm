import errno
import os

import pytest

from ccmlib import scylla_node
from ccmlib.scylla_node import _arg_value, _arg_values, aio_nowait_unsupported

pytestmark = pytest.mark.skipif(not hasattr(os, 'RWF_NOWAIT'), reason='Linux only')


@pytest.fixture(autouse=True)
def clear_probe_cache():
    scylla_node._AIO_NOWAIT_UNSUPPORTED.clear()


@pytest.mark.parametrize('err, expected', [(errno.EOPNOTSUPP, True), (errno.EAGAIN, None), (None, False)])
def test_aio_nowait_probe(tmp_path, monkeypatch, err, expected):
    def fake_preadv(fd, bufs, offset, flags):
        assert flags == os.RWF_NOWAIT
        if err:
            raise OSError(err, os.strerror(err))
        return 4096
    real_open = os.open
    monkeypatch.setattr(scylla_node.os, 'preadv', fake_preadv)
    # not every tmp_path filesystem accepts O_DIRECT (e.g. tmpfs before 6.6)
    monkeypatch.setattr(scylla_node.os, 'open', lambda path, flags, *a, **kw: real_open(path, flags & ~os.O_DIRECT, *a, **kw))
    assert aio_nowait_unsupported(str(tmp_path)) is expected
    assert os.listdir(tmp_path) == []


def test_aio_nowait_probe_missing_dir_uses_parent(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(scylla_node, '_probe_aio_nowait', lambda path: calls.append(path) or True)
    assert aio_nowait_unsupported(str(tmp_path / 'not' / 'yet')) is True
    assert calls == [str(tmp_path)]


def test_aio_nowait_probe_real_fs(tmp_path):
    # real syscall: must return a verdict (None = inconclusive) and clean up whatever the filesystem is
    assert aio_nowait_unsupported(str(tmp_path)) in (True, False, None)
    assert os.listdir(tmp_path) == []


def test_aio_nowait_probe_runs_once(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(scylla_node, '_probe_aio_nowait', lambda path: calls.append(path) or True)
    (tmp_path / 'a').mkdir()
    (tmp_path / 'b').mkdir()
    assert aio_nowait_unsupported(str(tmp_path / 'a')) is True
    assert aio_nowait_unsupported(str(tmp_path / 'b')) is True
    assert len(calls) == 1


def test_aio_nowait_probe_per_filesystem(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(scylla_node, '_probe_aio_nowait', lambda path: calls.append(path) or True)
    assert aio_nowait_unsupported(str(tmp_path)) is True
    assert aio_nowait_unsupported('/proc') is True
    assert aio_nowait_unsupported(str(tmp_path / 'missing')) is True
    assert len(calls) == 2


def test_aio_nowait_probe_inconclusive_not_cached(tmp_path, monkeypatch):
    results = [None, True]
    monkeypatch.setattr(scylla_node, '_probe_aio_nowait', lambda path: results.pop(0))
    assert aio_nowait_unsupported(str(tmp_path)) is None
    assert aio_nowait_unsupported(str(tmp_path)) is True
    assert aio_nowait_unsupported(str(tmp_path)) is True


@pytest.mark.parametrize('args, expected', [
    (['--kernel-page-cache', '1', '--smp', '1'], '1'),
    (['--kernel-page-cache=0'], '0'),
    (['--developer-mode', '--kernel-page-cache'], ''),
    (['--smp', '1'], None),
])
def test_arg_value(args, expected):
    assert _arg_value(args, '--kernel-page-cache') == expected


@pytest.mark.parametrize('args, expected', [
    (['--data-file-directories', '/a', '/b', '--smp', '1'], ['/a', '/b']),
    (['--data-file-directories=/a', '--data-file-directories', '/b'], ['/a', '/b']),
    (['--smp', '1'], []),
])
def test_arg_values(args, expected):
    assert _arg_values(args, '--data-file-directories') == expected


def test_docker_passes_aio_flags():
    # the probe judges page-cache use from ccm's args, so docker must forward them unchanged
    from ccmlib.scylla_docker_cluster import ScyllaDockerNode
    args = ['scylla', '--options-file', 'f', '--kernel-page-cache', '1', '--linux-aio-nowait', '0', '--smp', '1']
    filtered = ScyllaDockerNode.filter_args(list(args))
    assert _arg_value(filtered, '--kernel-page-cache') == '1'
    assert _arg_value(filtered, '--linux-aio-nowait') == '0'


def test_aio_nowait_probe_relative_path(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(scylla_node, '_probe_aio_nowait', lambda path: calls.append(path) or True)
    monkeypatch.chdir(tmp_path)
    assert aio_nowait_unsupported('commitlogs') is True
    assert calls == [str(tmp_path)]
