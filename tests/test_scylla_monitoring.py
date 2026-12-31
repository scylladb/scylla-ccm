"""Tests for the scylla-monitoring integration (MonitoringStack, targets, hooks, CLI)."""
import fcntl
import hashlib
import json
import os
import socket
import subprocess
import time
import pytest
from unittest.mock import Mock, patch

from ccmlib.scylla_monitoring import (
    MonitoringStack, _resolve_monitoring_dir, _BUILTIN_DASHBOARDS,
    _DATASOURCE_UID, SCYLLA_MONITORING_COMMIT, _clone_monitoring_repo, _dashboard_version, _generate_dashboards,
    _fix_dashboard_datasources, _postprocess_dashboards,
    _is_port_available, _find_available_port, _PINNED_IMAGE_VERSIONS,
)
from ccmlib.cluster import Cluster
from ccmlib.node import Status


class TestResolveMonitoringDir:
    """Tests for the _resolve_monitoring_dir helper."""

    def test_explicit_dir_exists(self, tmp_path):
        d = str(tmp_path)
        assert _resolve_monitoring_dir(d) == d

    def test_explicit_dir_not_exists(self, monkeypatch):
        monkeypatch.delenv('SCYLLA_MONITORING_DIR', raising=False)
        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value='/nonexistent'):
            assert _resolve_monitoring_dir('/nonexistent/path') is None

    def test_env_var(self, tmp_path, monkeypatch):
        d = str(tmp_path)
        monkeypatch.setenv('SCYLLA_MONITORING_DIR', d)
        assert _resolve_monitoring_dir() == d

    def test_env_var_not_exists(self, monkeypatch):
        monkeypatch.delenv('SCYLLA_MONITORING_DIR', raising=False)
        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value='/nonexistent'):
            assert _resolve_monitoring_dir() is None

    def test_default_ccm_dir(self, tmp_path, monkeypatch):
        default_dir = tmp_path / '.ccm' / 'scylla-monitoring'
        default_dir.mkdir(parents=True)
        monkeypatch.delenv('SCYLLA_MONITORING_DIR', raising=False)
        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value=str(default_dir)):
            # Leftover of a failed clone: ignored, so the clone is retried.
            (default_dir / 'grafana').mkdir()
            assert _resolve_monitoring_dir() is None
            (default_dir / '.ccm-clone-complete').touch()
            assert _resolve_monitoring_dir() == str(default_dir)

    def test_explicit_takes_priority_over_env(self, tmp_path, monkeypatch):
        explicit = tmp_path / 'explicit'
        explicit.mkdir()
        env_dir = tmp_path / 'env'
        env_dir.mkdir()
        monkeypatch.setenv('SCYLLA_MONITORING_DIR', str(env_dir))
        assert _resolve_monitoring_dir(str(explicit)) == str(explicit)

    def test_cluster_dir(self, tmp_path, monkeypatch):
        cluster_local = tmp_path / 'cluster' / 'scylla-monitoring'
        cluster_local.mkdir(parents=True)
        monkeypatch.delenv('SCYLLA_MONITORING_DIR', raising=False)
        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value='/nonexistent'):
            assert _resolve_monitoring_dir(cluster_dir=str(tmp_path / 'cluster')) == str(cluster_local)

    def test_cluster_dir_takes_priority_over_default(self, tmp_path, monkeypatch):
        cluster_local = tmp_path / 'cluster' / 'scylla-monitoring'
        cluster_local.mkdir(parents=True)
        default_dir = tmp_path / '.ccm' / 'scylla-monitoring'
        default_dir.mkdir(parents=True)
        monkeypatch.delenv('SCYLLA_MONITORING_DIR', raising=False)
        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value=str(default_dir)):
            assert _resolve_monitoring_dir(cluster_dir=str(tmp_path / 'cluster')) == str(cluster_local)

    def test_none_when_nothing_available(self, monkeypatch):
        monkeypatch.delenv('SCYLLA_MONITORING_DIR', raising=False)
        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value='/nonexistent'):
            assert _resolve_monitoring_dir() is None


class TestDefaultPorts:
    """Tests for MonitoringStack.default_ports."""

    def test_default_cluster_id_0(self):
        ports = MonitoringStack.default_ports(0)
        assert ports == {
            'grafana_port': 3000,
            'prometheus_port': 9090,
            'alertmanager_port': 9093,
        }

    def test_cluster_id_1(self):
        ports = MonitoringStack.default_ports(1)
        assert ports == {
            'grafana_port': 3010,
            'prometheus_port': 9101,  # 9100 is node_exporter's
            'alertmanager_port': 9103,
        }

    def test_cluster_id_9_skips_scylla_metrics_port(self):
        assert MonitoringStack.default_ports(9)['prometheus_port'] == 9181

    def test_find_available_port_skips_scylla_host_ports(self):
        with patch('ccmlib.scylla_monitoring._is_port_available', side_effect=lambda p, h: p >= 9100):
            assert _find_available_port(9095) == 9101

    def test_cluster_id_5(self):
        ports = MonitoringStack.default_ports(5)
        assert ports == {
            'grafana_port': 3050,
            'prometheus_port': 9140,
            'alertmanager_port': 9143,
        }

    def test_two_clusters_no_overlap(self):
        ports_0 = MonitoringStack.default_ports(0)
        ports_1 = MonitoringStack.default_ports(1)
        all_ports_0 = set(ports_0.values())
        all_ports_1 = set(ports_1.values())
        assert not all_ports_0.intersection(all_ports_1)


class TestGenerateTargetsYaml:
    """Tests for MonitoringStack._generate_targets_yaml."""

    def _make_mock_cluster(self, nodes_config):
        """Create a mock cluster with the given node configuration.

        nodes_config: list of (address, status, data_center) tuples
        """
        cluster = Mock()
        cluster.name = 'test_cluster'
        cluster.get_path.return_value = '/tmp/test_cluster'
        cluster._config_options = {}

        mock_nodes = []
        for addr, status, dc in nodes_config:
            node = Mock()
            node.address.return_value = addr
            node.get_config_options.return_value = {}
            node.status = status
            node.data_center = dc
            node.is_running.return_value = status in (Status.UP, Status.DECOMMISSIONED)
            mock_nodes.append(node)

        cluster.nodelist.return_value = mock_nodes
        return cluster

    def test_single_dc_multiple_nodes(self):
        cluster = self._make_mock_cluster([
            ('127.0.0.1', Status.UP, 'dc1'),
            ('127.0.0.2', Status.UP, 'dc1'),
            ('127.0.0.3', Status.UP, 'dc1'),
        ])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert len(targets) == 1
        assert targets[0]['labels']['cluster'] == 'test_cluster'
        assert targets[0]['labels']['dc'] == 'dc1'
        assert set(targets[0]['targets']) == {'127.0.0.1:9180', '127.0.0.2:9180', '127.0.0.3:9180'}

    def test_multi_dc(self):
        cluster = self._make_mock_cluster([
            ('127.0.0.1', Status.UP, 'dc1'),
            ('127.0.0.2', Status.UP, 'dc1'),
            ('127.0.0.3', Status.UP, 'dc2'),
        ])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert len(targets) == 2
        dc_map = {t['labels']['dc']: t for t in targets}
        assert set(dc_map['dc1']['targets']) == {'127.0.0.1:9180', '127.0.0.2:9180'}
        assert dc_map['dc2']['targets'] == ['127.0.0.3:9180']

    def test_excludes_down_nodes(self):
        cluster = self._make_mock_cluster([
            ('127.0.0.1', Status.UP, 'dc1'),
            ('127.0.0.2', Status.DOWN, 'dc1'),
            ('127.0.0.3', Status.UP, 'dc1'),
        ])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert len(targets) == 1
        assert set(targets[0]['targets']) == {'127.0.0.1:9180', '127.0.0.3:9180'}

    def test_excludes_uninitialized_nodes(self):
        cluster = self._make_mock_cluster([
            ('127.0.0.1', Status.UP, 'dc1'),
            ('127.0.0.2', Status.UNINITIALIZED, 'dc1'),
        ])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert len(targets) == 1
        assert targets[0]['targets'] == ['127.0.0.1:9180']

    def test_excludes_decommissioned_nodes(self):
        cluster = self._make_mock_cluster([
            ('127.0.0.1', Status.UP, 'dc1'),
            ('127.0.0.2', Status.DECOMMISSIONED, 'dc1'),
        ])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert len(targets) == 1
        assert targets[0]['targets'] == ['127.0.0.1:9180']

    def test_empty_cluster(self):
        cluster = self._make_mock_cluster([])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert targets == []

    def test_all_nodes_down(self):
        cluster = self._make_mock_cluster([
            ('127.0.0.1', Status.DOWN, 'dc1'),
            ('127.0.0.2', Status.DOWN, 'dc1'),
        ])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert targets == []

    def test_default_datacenter(self):
        """Nodes with data_center=None should use 'datacenter1'."""
        cluster = self._make_mock_cluster([
            ('127.0.0.1', Status.UP, None),
            ('127.0.0.2', Status.UP, None),
        ])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert len(targets) == 1
        assert targets[0]['labels']['dc'] == 'datacenter1'

    def test_mixed_statuses_and_dcs(self):
        cluster = self._make_mock_cluster([
            ('127.0.0.1', Status.UP, 'dc1'),
            ('127.0.0.2', Status.DOWN, 'dc1'),
            ('127.0.0.3', Status.UP, 'dc2'),
            ('127.0.0.4', Status.DECOMMISSIONED, 'dc2'),
            ('127.0.0.5', Status.UNINITIALIZED, 'dc1'),
        ])
        stack = MonitoringStack(cluster)
        targets = stack._generate_targets_yaml()

        assert len(targets) == 2
        dc_map = {t['labels']['dc']: t for t in targets}
        assert dc_map['dc1']['targets'] == ['127.0.0.1:9180']
        assert dc_map['dc2']['targets'] == ['127.0.0.3:9180']


class TestTargetsFile:
    """Tests for writing scylla_servers.yml, via both the private write path
    (_write_targets_file) and the public entry point (update_targets)."""

    def test_atomic_write(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')

        targets = [
            {"targets": ["127.0.0.1"], "labels": {"cluster": "test", "dc": "dc1"}}
        ]
        stack._write_targets_file(targets)

        targets_file = tmp_path / 'monitoring' / 'prometheus' / 'targets' / 'scylla_servers.yml'
        assert targets_file.exists()

        with open(targets_file) as f:
            data = json.load(f)
        assert data == targets

    def test_overwrite_existing(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')

        # Write initial targets
        initial = [{"targets": ["127.0.0.1"], "labels": {"cluster": "test", "dc": "dc1"}}]
        stack._write_targets_file(initial)

        # Overwrite with updated targets
        updated = [
            {"targets": ["127.0.0.1", "127.0.0.2"], "labels": {"cluster": "test", "dc": "dc1"}}
        ]
        stack._write_targets_file(updated)

        targets_file = tmp_path / 'monitoring' / 'prometheus' / 'targets' / 'scylla_servers.yml'
        with open(targets_file) as f:
            data = json.load(f)
        assert data == updated

    def test_update_targets_writes_correct_file(self, tmp_path):
        cluster = Mock()
        cluster.name = 'mytest'
        cluster.get_path.return_value = str(tmp_path)
        cluster._config_options = {}

        node1 = Mock()
        node1.address.return_value = '127.0.0.1'
        node1.get_config_options.return_value = {}
        node1.status = Status.UP
        node1.data_center = 'dc1'

        node2 = Mock()
        node2.address.return_value = '127.0.0.2'
        node2.get_config_options.return_value = {}
        node2.status = Status.UP
        node2.data_center = 'dc1'

        cluster.nodelist.return_value = [node1, node2]

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')

        stack.update_targets()

        targets_file = tmp_path / 'monitoring' / 'prometheus' / 'targets' / 'scylla_servers.yml'
        with open(targets_file) as f:
            data = json.load(f)

        assert len(data) == 1
        assert data[0]['labels']['cluster'] == 'mytest'
        assert data[0]['labels']['dc'] == 'dc1'
        assert set(data[0]['targets']) == {'127.0.0.1:9180', '127.0.0.2:9180'}


class TestWritePrometheusConfig:
    """Tests for MonitoringStack._write_prometheus_config."""

    def test_writes_config_file(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')

        stack._write_prometheus_config()

        config_file = tmp_path / 'monitoring' / 'prometheus' / 'prometheus.yml'
        assert config_file.exists()

        content = config_file.read_text()
        assert 'scrape_interval: 20s' in content
        assert 'scylla_servers.yml' in content
        assert '9180' not in content  # the port comes from each node's target

    def test_creates_directory_if_needed(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')

        stack._write_prometheus_config()

        assert (tmp_path / 'monitoring' / 'prometheus').is_dir()


class TestWriteGrafanaProvisioning:
    """Tests for MonitoringStack._write_grafana_provisioning."""

    def test_writes_datasource_config(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster, prometheus_port=9100)
        stack._working_dir = str(tmp_path / 'monitoring')

        stack._write_grafana_provisioning()

        datasource_file = (tmp_path / 'monitoring' / 'grafana' /
                          'provisioning' / 'datasources' / 'prometheus.yml')
        assert datasource_file.exists()

        content = datasource_file.read_text()
        assert 'http://127.0.0.1:9100' in content
        assert 'isDefault: true' in content
        assert _DATASOURCE_UID in content

    def test_always_writes_dashboard_provisioning(self, tmp_path):
        """Dashboard provisioning is always created (built-in dashboards)."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')

        stack._write_grafana_provisioning()

        dashboard_config = (tmp_path / 'monitoring' / 'grafana' /
                           'provisioning' / 'dashboards' / 'dashboards.yml')
        assert dashboard_config.exists()

    def test_writes_builtin_dashboard_files(self, tmp_path):
        """Built-in Scylla dashboards should be written when generation is unavailable."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')
        stack.monitoring_dir = None  # Force no monitoring dir

        stack._write_grafana_provisioning()

        dashboards_dir = tmp_path / 'monitoring' / 'grafana' / 'dashboards'
        assert dashboards_dir.is_dir()

        # Should have at least the overview dashboard
        overview = dashboards_dir / 'scylla-overview.json'
        assert overview.exists()

        data = json.loads(overview.read_text())
        assert data['title'] == 'Scylla Overview'
        assert len(data['panels']) >= 4

    def test_generation_called_when_monitoring_dir_set(self, tmp_path):
        """When monitoring_dir is set, _generate_dashboards should be called."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        monitoring_dir = tmp_path / 'scylla-monitoring'
        monitoring_dir.mkdir()

        stack = MonitoringStack(cluster, monitoring_dir=str(monitoring_dir))
        stack._working_dir = str(tmp_path / 'monitoring')

        with patch('ccmlib.scylla_monitoring._generate_dashboards',
                   return_value=3) as mock_gen:
            stack._write_grafana_provisioning()

        mock_gen.assert_called_once_with(
            str(monitoring_dir),
            str(tmp_path / 'monitoring' / 'grafana' / 'dashboards'),
            'master')


class TestBuiltinDashboards:
    """Tests for the built-in Scylla dashboard definitions."""

    def test_builtin_dashboards_are_valid_json(self):
        """Each built-in dashboard should produce valid JSON with required fields."""
        for filename, dashboard_fn in _BUILTIN_DASHBOARDS.items():
            assert filename.endswith('.json')
            dashboard = dashboard_fn()
            assert isinstance(dashboard, dict)
            assert 'title' in dashboard
            assert 'panels' in dashboard
            assert 'uid' in dashboard
            # Round-trip through JSON to verify serialisability
            json.loads(json.dumps(dashboard))

    def test_overview_dashboard_has_key_panels(self):
        """The overview dashboard should cover the most important metrics."""
        dashboard = _BUILTIN_DASHBOARDS['scylla-overview.json']()
        panel_titles = {p['title'] for p in dashboard['panels']}
        assert 'CPU Utilization' in panel_titles
        assert 'CQL Requests / sec' in panel_titles

    def test_overview_dashboard_references_correct_datasource(self):
        """All panels should reference the provisioned datasource UID."""
        dashboard = _BUILTIN_DASHBOARDS['scylla-overview.json']()
        for panel in dashboard['panels']:
            for target in panel.get('targets', []):
                ds = target.get('datasource', {})
                assert ds.get('uid') == _DATASOURCE_UID, \
                    f"Panel '{panel['title']}' should reference {_DATASOURCE_UID}"

    def test_write_builtin_dashboards(self, tmp_path):
        """_write_builtin_dashboards should create JSON files on disk."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        dest = str(tmp_path / 'dashboards')
        os.makedirs(dest)
        stack._write_builtin_dashboards(dest)

        for filename in _BUILTIN_DASHBOARDS:
            filepath = os.path.join(dest, filename)
            assert os.path.exists(filepath)
            with open(filepath) as f:
                data = json.load(f)
            assert 'panels' in data


class TestCloneMonitoringRepo:
    """Tests for _clone_monitoring_repo."""

    def test_successful_clone(self, tmp_path):
        target = str(tmp_path / 'scylla-monitoring')
        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            assert _clone_monitoring_repo(target) is True
            cmds = [c[0][0] for c in mock_run.call_args_list]
            assert any('--depth' in c and SCYLLA_MONITORING_COMMIT in c for c in cmds)
            assert cmds[-1][-1] == 'FETCH_HEAD'

    def test_clone_failure(self, tmp_path):
        target = str(tmp_path / 'scylla-monitoring')
        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=128, stdout='', stderr='fatal')
            assert _clone_monitoring_repo(target) is False

    def test_git_not_installed(self, tmp_path):
        target = str(tmp_path / 'scylla-monitoring')
        with patch('subprocess.run', side_effect=FileNotFoundError):
            assert _clone_monitoring_repo(target) is False

    def test_clone_timeout(self, tmp_path):
        target = str(tmp_path / 'scylla-monitoring')
        with patch('subprocess.run', side_effect=subprocess.TimeoutExpired('git', 300)):
            assert _clone_monitoring_repo(target) is False


class TestGenerateDashboards:
    """Tests for _generate_dashboards."""

    def test_generates_from_templates(self, tmp_path):
        """Should run make_dashboards.py for each .template.json file."""
        monitoring_dir = tmp_path / 'scylla-monitoring'
        monitoring_dir.mkdir()
        (monitoring_dir / 'make_dashboards.py').write_text('# script')
        grafana_dir = monitoring_dir / 'grafana'
        grafana_dir.mkdir()
        (grafana_dir / 'types.json').write_text('{}')
        (grafana_dir / 'scylla-overview.template.json').write_text('{}')
        (grafana_dir / 'scylla-cql.template.json').write_text('{}')
        (grafana_dir / 'not-a-template.json').write_text('{}')

        output = str(tmp_path / 'output')

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            count = _generate_dashboards(str(monitoring_dir), output)

        # Should have called for 2 template files, not the non-template
        assert count == 2
        assert mock_run.call_count == 2

    def test_returns_zero_on_missing_script(self, tmp_path):
        """Should return 0 if make_dashboards.py is missing."""
        monitoring_dir = tmp_path / 'scylla-monitoring'
        monitoring_dir.mkdir()
        (monitoring_dir / 'grafana').mkdir()
        (monitoring_dir / 'grafana' / 'types.json').write_text('{}')
        # No make_dashboards.py

        count = _generate_dashboards(str(monitoring_dir), str(tmp_path / 'out'))
        assert count == 0

    def test_partial_failure(self, tmp_path):
        """Should count only successful generations."""
        monitoring_dir = tmp_path / 'scylla-monitoring'
        monitoring_dir.mkdir()
        (monitoring_dir / 'make_dashboards.py').write_text('# script')
        grafana_dir = monitoring_dir / 'grafana'
        grafana_dir.mkdir()
        (grafana_dir / 'types.json').write_text('{}')
        (grafana_dir / 'a.template.json').write_text('{}')
        (grafana_dir / 'b.template.json').write_text('{}')

        call_count = [0]

        def side_effect(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                return Mock(returncode=0, stdout='', stderr='')
            return Mock(returncode=1, stdout='', stderr='error')

        with patch('subprocess.run', side_effect=side_effect):
            count = _generate_dashboards(str(monitoring_dir), str(tmp_path / 'out'))

        assert count == 1


class TestFixDashboardDatasources:
    """Tests for _fix_dashboard_datasources and _postprocess_dashboards."""

    def test_replaces_hardcoded_prometheus_uid(self):
        dashboard = {
            "panels": [{
                "datasource": {"type": "prometheus", "uid": "P1809F7CD0C75ACF3"},
                "targets": [{
                    "datasource": {"type": "prometheus", "uid": "OLD_UID"},
                    "expr": "up",
                }],
            }]
        }
        _fix_dashboard_datasources(dashboard)
        assert dashboard["panels"][0]["datasource"] == {
            "type": "prometheus", "uid": _DATASOURCE_UID}
        assert dashboard["panels"][0]["targets"][0]["datasource"] == {
            "type": "prometheus", "uid": _DATASOURCE_UID}

    def test_converts_string_prometheus_to_uid_object(self):
        """String 'prometheus' refs must become UID objects for Grafana."""
        dashboard = {
            "panels": [{"datasource": "prometheus"}],
            "templating": {"list": [{"datasource": "prometheus", "name": "cluster"}]},
        }
        _fix_dashboard_datasources(dashboard)
        expected = {"type": "prometheus", "uid": _DATASOURCE_UID}
        assert dashboard["panels"][0]["datasource"] == expected
        assert dashboard["templating"]["list"][0]["datasource"] == expected

    def test_adds_uid_to_prometheus_without_uid(self):
        dashboard = {
            "panels": [{"datasource": {"type": "prometheus"}}]
        }
        _fix_dashboard_datasources(dashboard)
        assert dashboard["panels"][0]["datasource"] == {
            "type": "prometheus", "uid": _DATASOURCE_UID}

    def test_leaves_non_prometheus_datasource_alone(self):
        dashboard = {
            "panels": [{"datasource": {"type": "datasource", "uid": "grafana"}}]
        }
        _fix_dashboard_datasources(dashboard)
        assert dashboard["panels"][0]["datasource"]["uid"] == "grafana"

    def test_leaves_non_prometheus_string_datasource_alone(self):
        dashboard = {"panels": [{"datasource": "loki"}]}
        _fix_dashboard_datasources(dashboard)
        assert dashboard["panels"][0]["datasource"] == "loki"

    def test_leaves_null_datasource_alone(self):
        dashboard = {"panels": [{"datasource": None}]}
        _fix_dashboard_datasources(dashboard)
        assert dashboard["panels"][0]["datasource"] is None

    def test_postprocess_rewrites_files(self, tmp_path):
        dash = {
            "panels": [{
                "datasource": "prometheus",
                "targets": [{"datasource": {"type": "prometheus", "uid": "OLD"}}],
            }],
            "templating": {"list": [{"datasource": "prometheus"}]},
        }
        fpath = tmp_path / "test.json"
        fpath.write_text(json.dumps(dash))

        _postprocess_dashboards(str(tmp_path))

        result = json.loads(fpath.read_text())
        expected = {"type": "prometheus", "uid": _DATASOURCE_UID}
        assert result["panels"][0]["datasource"] == expected
        assert result["panels"][0]["targets"][0]["datasource"] == expected
        assert result["templating"]["list"][0]["datasource"] == expected


class TestEnsureMonitoringRepo:
    """Tests for MonitoringStack._ensure_monitoring_repo."""

    def test_uses_existing_repo(self, tmp_path):
        """A finished (marked) clone is used without cloning."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = None

        fake_dir = tmp_path / 'default_monitoring'
        (fake_dir / 'grafana').mkdir(parents=True)
        (fake_dir / '.ccm-clone-complete').touch()

        with patch('ccmlib.scylla_monitoring._default_monitoring_dir',
                   return_value=str(fake_dir)), \
                patch('ccmlib.scylla_monitoring._clone_monitoring_repo') as mock_clone:
            stack._ensure_monitoring_repo()

        mock_clone.assert_not_called()

        assert stack.monitoring_dir == str(fake_dir)

    def test_clones_when_no_repo(self, tmp_path):
        """Clones into a temp dir, then renames a marked checkout over any unfinished one."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = None

        fake_dir = tmp_path / 'nonexistent'
        (fake_dir / 'grafana').mkdir(parents=True)  # interrupted earlier clone, no marker

        def clone(target):
            assert target != str(fake_dir)
            (tmp_path / 'cloned-into').write_text(target)
            os.makedirs(os.path.join(target, 'grafana'))
            return True

        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value=str(fake_dir)):
            with patch('ccmlib.scylla_monitoring._clone_monitoring_repo',
                       side_effect=clone) as mock_clone:
                stack._ensure_monitoring_repo()
                stack._ensure_monitoring_repo()

        mock_clone.assert_called_once()
        assert stack.monitoring_dir == str(fake_dir)
        assert (fake_dir / '.ccm-clone-complete').exists()
        assert not os.path.exists((tmp_path / 'cloned-into').read_text())
        # The unrecognized dir that was there is moved aside, never deleted.
        backups = [p for p in tmp_path.iterdir() if p.name.startswith('nonexistent.bak-')]
        assert len(backups) == 1 and (backups[0] / 'grafana').is_dir()

    def test_reclone_removes_empty_dir_and_stale_temp_clones(self, tmp_path):
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = None
        fake_dir = tmp_path / 'mon'
        fake_dir.mkdir()
        (tmp_path / '.scylla-monitoring-clone-dead').mkdir()
        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value=str(fake_dir)), \
                patch('ccmlib.scylla_monitoring._clone_monitoring_repo', return_value=True):
            stack._ensure_monitoring_repo()
        assert (fake_dir / '.ccm-clone-complete').exists()
        assert sorted(p.name for p in tmp_path.iterdir()) == ['mon', 'mon.lock']

    def test_fallback_when_clone_fails(self, tmp_path):
        """monitoring_dir stays None when clone fails."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = None

        fake_dir = str(tmp_path / 'nonexistent')

        with patch('ccmlib.scylla_monitoring._default_monitoring_dir', return_value=fake_dir):
            with patch('ccmlib.scylla_monitoring._clone_monitoring_repo',
                       return_value=False):
                stack._ensure_monitoring_repo()

        assert stack.monitoring_dir is None
        assert [p.name for p in tmp_path.iterdir() if 'clone' in p.name] == []  # temp dir removed


class TestGrafanaProvisioningWithGeneration:
    """Tests for dashboard generation in _write_grafana_provisioning."""

    def test_uses_generated_dashboards_when_available(self, tmp_path):
        """Should prefer generated dashboards over built-in."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')
        stack.monitoring_dir = str(tmp_path / 'fake-monitoring')

        with patch('ccmlib.scylla_monitoring._generate_dashboards',
                   return_value=5) as mock_gen:
            stack._write_grafana_provisioning()

        mock_gen.assert_called_once()
        # Verify dashboard provisioning config was created
        config = (tmp_path / 'monitoring' / 'grafana' /
                  'provisioning' / 'dashboards' / 'dashboards.yml')
        assert config.exists()

    def test_falls_back_to_builtin_when_generation_fails(self, tmp_path):
        """Should write built-in dashboards when generation returns 0."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')
        stack.monitoring_dir = str(tmp_path / 'fake-monitoring')

        with patch('ccmlib.scylla_monitoring._generate_dashboards',
                   return_value=0):
            stack._write_grafana_provisioning()

        # Built-in dashboards should exist
        overview = (tmp_path / 'monitoring' / 'grafana' /
                    'dashboards' / 'scylla-overview.json')
        assert overview.exists()
        data = json.loads(overview.read_text())
        assert data['title'] == 'Scylla Overview'

    def test_reuses_generated_dashboards_while_stamp_matches(self, tmp_path):
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')
        stack.monitoring_dir = str(tmp_path / 'fake-monitoring')
        (tmp_path / 'fake-monitoring' / 'grafana').mkdir(parents=True)
        (tmp_path / 'fake-monitoring' / 'grafana' / 'scylla-overview.template.json').write_text('{}')
        dash = tmp_path / 'monitoring' / 'grafana' / 'dashboards'

        def gen(monitoring_dir, out, version):
            (dash / 'scylla-overview.2026.1.json').write_text('{}')
            return 1

        with patch('ccmlib.scylla_monitoring._generate_dashboards', side_effect=gen) as mock_gen, \
                patch('ccmlib.scylla_monitoring._dashboard_version', return_value='2026.1') as version:
            stack._write_grafana_provisioning()
            stack._write_grafana_provisioning()
            assert mock_gen.call_count == 1
            assert stack._home_dashboard_filename == 'scylla-overview.2026.1.json'
            version.return_value = '2026.2'  # e.g. after an upgrade
            stack._write_grafana_provisioning()
            assert mock_gen.call_count == 2

    def test_dashboards_stamp_tracks_template_edits_and_partial_runs(self, tmp_path):
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')
        mon = tmp_path / 'mon'
        (mon / 'grafana').mkdir(parents=True)
        tmpl = mon / 'grafana' / 'scylla-overview.template.json'
        tmpl.write_text('{}')
        (mon / 'grafana' / 'scylla-cql.template.json').write_text('{}')
        stack.monitoring_dir = str(mon)
        dash = tmp_path / 'monitoring' / 'grafana' / 'dashboards'

        def gen(monitoring_dir, out, version, ok=2):
            for i in range(ok):
                (dash / f'd{i}.json').write_text('{}')
            return ok

        with patch('ccmlib.scylla_monitoring._dashboard_version', return_value='2026.1'), \
                patch('ccmlib.scylla_monitoring._generate_dashboards',
                      side_effect=lambda *a: gen(*a, ok=1)) as mock_gen:
            stack._write_grafana_provisioning()
            stack._write_grafana_provisioning()  # one of two templates failed: retried
            assert mock_gen.call_count == 2
            mock_gen.side_effect = gen
            stack._write_grafana_provisioning()
            stack._write_grafana_provisioning()
            assert mock_gen.call_count == 3
            os.utime(tmpl, (time.time() + 10, time.time() + 10))  # uncommitted edit
            stack._write_grafana_provisioning()
            assert mock_gen.call_count == 4

    def test_falls_back_to_builtin_when_no_monitoring_dir(self, tmp_path):
        """Should write built-in dashboards when monitoring_dir is None."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)

        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')
        stack.monitoring_dir = None

        stack._write_grafana_provisioning()

        overview = (tmp_path / 'monitoring' / 'grafana' /
                    'dashboards' / 'scylla-overview.json')
        assert overview.exists()


def _pin_versions(stack, path):
    """Give *stack* a hermetic monitoring dir with a versions.sh."""
    (path / 'versions.sh').write_text(
        'PROMETHEUS_VERSION=v3.14.0\nALERT_MANAGER_VERSION=v0.34.1\nGRAFANA_VERSION=13.2.2\n')
    stack.monitoring_dir = str(path)


class TestContainerManagement:
    """Tests for Docker container start/stop operations."""

    def test_container_names(self):
        cluster = Mock()
        cluster.name = 'mycluster'
        cluster.get_path.return_value = '/home/u/.dtest-abc/mycluster'
        stack = MonitoringStack(cluster)
        h = hashlib.sha1(b'/home/u/.dtest-abc/mycluster').hexdigest()[:8]

        assert stack._container_name('prometheus') == f'ccm-mycluster-{h}-prometheus'
        assert stack._container_name('grafana') == f'ccm-mycluster-{h}-grafana'
        assert stack._container_name('alertmanager') == f'ccm-mycluster-{h}-alertmanager'

    def test_container_names_differ_for_same_name_in_different_ccm_dirs(self):
        a, b = Mock(), Mock()
        a.name = b.name = 'test'
        a.get_path.return_value = '/tmp/a/.ccm/test'
        b.get_path.return_value = '/tmp/b/.ccm/test'
        assert MonitoringStack(a)._container_name('prometheus') != MonitoringStack(b)._container_name('prometheus')

    def test_start_prometheus_joins_podman_cluster_networks(self, tmp_path):
        """Rootless podman can't reach node IPs from the host: Prometheus joins the rack networks."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        cluster.network_topology.rack_networks = {
            ('dc1', 'r1'): {'network_name': 'ccm-net-r1'},
            ('dc1', 'r2'): {'network_name': 'ccm-net-r2'},
        }
        stack = MonitoringStack(cluster, prometheus_port=9100)
        _pin_versions(stack, tmp_path)
        stack._working_dir = str(tmp_path)
        with patch('subprocess.run') as mock_run, patch.object(stack, '_is_podman', return_value=True):
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            stack._start_prometheus(str(tmp_path), str(tmp_path))
        cmd = mock_run.call_args[0][0]
        assert '--net=host' not in cmd
        networks = [cmd[i + 1] for i, a in enumerate(cmd) if a == '--network']
        assert networks == ['podman', 'ccm-net-r1', 'ccm-net-r2']
        assert cmd[cmd.index('-p') + 1] == '127.0.0.1:9100:9100'
        assert '--web.listen-address=0.0.0.0:9100' in cmd

    def test_update_targets_connects_new_rack_network(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        cluster.nodelist.return_value = []
        cluster.is_podman.return_value = True
        cluster.network_topology.rack_networks = {
            ('dc1', 'r1'): {'network_name': 'ccm-net-r1'},
            ('dc1', 'r2'): {'network_name': 'ccm-net-r2'},
        }
        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path)
        inspect = Mock(returncode=0, stdout='{"podman": {}, "ccm-net-r1": {}}', stderr='')
        with patch('subprocess.run', return_value=inspect) as mock_run, \
                patch.object(stack, '_is_podman', return_value=True):
            stack.update_targets()
        connects = [c[0][0] for c in mock_run.call_args_list if c[0][0][1:3] == ['network', 'connect']]
        assert connects == [['podman', 'network', 'connect', 'ccm-net-r2', stack._container_name('prometheus')]]

    def test_prometheus_loads_recording_rules_from_checkout(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster, prometheus_port=9100)
        _pin_versions(stack, tmp_path)
        (tmp_path / 'prometheus' / 'prom_rules').mkdir(parents=True)
        stack._working_dir = str(tmp_path / 'monitoring')
        stack._write_prometheus_config()
        config = (tmp_path / 'monitoring' / 'prometheus' / 'prometheus.yml').read_text()
        assert '/etc/prometheus/prom_rules/*.yml' in config
        with patch('subprocess.run') as mock_run, patch.object(stack, '_is_podman', return_value=False):
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            stack._start_prometheus(str(tmp_path), str(tmp_path))
        cmd = mock_run.call_args[0][0]
        assert f'{tmp_path}/prometheus/prom_rules:/etc/prometheus/prom_rules:ro,z' in cmd

    def test_has_containers_sees_exited_containers(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(cluster)
        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout=stack._container_name('grafana') + '\n')
            assert stack.has_containers()
        assert mock_run.call_count == 1
        assert '-a' in mock_run.call_args[0][0]

    def test_stop_calls_docker_stop_and_rm(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(cluster)
        names = {stack._container_name(s) for s in ('prometheus', 'grafana', 'alertmanager')}

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout='')
            stack.stop()

            # docker stop + docker rm for each of 3 services, then one `ps -a` to confirm removal
            assert mock_run.call_count == 7
            calls = mock_run.call_args_list

            # Check stop calls
            stop_calls = [c for c in calls if c[0][0][1] == 'stop']
            assert len(stop_calls) == 3
            stopped_names = {c[0][0][2] for c in stop_calls}
            assert stopped_names == names

            # Check rm calls
            rm_calls = [c for c in calls if c[0][0][1] == 'rm']
            assert len(rm_calls) == 3
            removed_names = {c[0][0][3] for c in rm_calls}
            assert removed_names == names

    def test_start_prometheus_podman_runs_as_host_uid(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        cluster.get_container_client.return_value.runtime_name = 'podman'
        stack = MonitoringStack(cluster, prometheus_port=9100)
        _pin_versions(stack, tmp_path)
        stack._working_dir = str(tmp_path)
        (tmp_path / 'prometheus').mkdir()
        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            stack._start_prometheus(str(tmp_path), str(tmp_path))
            cmd = mock_run.call_args[0][0]
            assert cmd[0] == 'podman'
            assert '--userns=keep-id' in cmd
            assert f'{os.getuid()}:{os.getgid()}' in cmd

    def test_start_prometheus_calls_docker_run(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster, prometheus_port=9100)
        (tmp_path / 'versions.sh').write_text(
            'PROMETHEUS_VERSION=v3.14.0\nALERT_MANAGER_VERSION=v0.34.1\nGRAFANA_VERSION=13.2.2\n')
        stack.monitoring_dir = str(tmp_path)
        stack._working_dir = str(tmp_path / 'monitoring')

        # Create required files
        config_dir = tmp_path / 'monitoring' / 'prometheus'
        config_dir.mkdir(parents=True)
        (config_dir / 'prometheus.yml').write_text('global: {}')

        targets_dir = str(config_dir / 'targets')
        data_dir = str(tmp_path / 'monitoring' / 'data' / 'prometheus_data')
        os.makedirs(targets_dir, exist_ok=True)
        os.makedirs(data_dir, exist_ok=True)

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            with patch.object(stack, '_is_podman', return_value=False), \
                    patch.object(stack, '_is_rootless_docker', return_value=False):
                stack._start_prometheus(targets_dir, data_dir)

            mock_run.assert_called_once()
            cmd = mock_run.call_args[0][0]
            assert cmd[0:3] == ['docker', 'run', '-d']
            assert '--net=host' in cmd
            assert '--web.listen-address=127.0.0.1:9100' in cmd
            assert '--userns=keep-id' not in cmd
            assert 'docker.io/prom/prometheus:v3.14.0' in cmd

    def test_start_grafana_calls_docker_run(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster, grafana_port=3010)
        stack._is_rootless_docker = lambda: False
        (tmp_path / 'versions.sh').write_text(
            'PROMETHEUS_VERSION=v3.14.0\nALERT_MANAGER_VERSION=v0.34.1\nGRAFANA_VERSION=13.2.2\n')
        stack.monitoring_dir = str(tmp_path)
        stack._working_dir = str(tmp_path / 'monitoring')

        provisioning_dir = tmp_path / 'monitoring' / 'grafana' / 'provisioning'
        provisioning_dir.mkdir(parents=True)
        dashboards_dir = tmp_path / 'monitoring' / 'grafana' / 'dashboards'
        dashboards_dir.mkdir(parents=True)

        with patch('subprocess.run') as mock_run, patch.object(stack, '_is_podman', return_value=False):
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            stack._start_grafana()

            mock_run.assert_called_once()
            cmd = mock_run.call_args[0][0]
            assert cmd[0:3] == ['docker', 'run', '-d']
            assert '--net=host' in cmd
            assert 'GF_SERVER_HTTP_ADDR=127.0.0.1' in cmd
            assert 'GF_SERVER_HTTP_PORT=3010' in cmd
            assert 'docker.io/grafana/grafana:13.2.2' in cmd

    def test_start_grafana_always_mounts_dashboards(self, tmp_path):
        """Grafana container should always mount the dashboards directory."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        _pin_versions(stack, tmp_path)
        stack._working_dir = str(tmp_path / 'monitoring')

        dashboards_dir = tmp_path / 'monitoring' / 'grafana' / 'dashboards'
        dashboards_dir.mkdir(parents=True)
        provisioning_dir = tmp_path / 'monitoring' / 'grafana' / 'provisioning'
        provisioning_dir.mkdir(parents=True)

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            stack._start_grafana()

            cmd = mock_run.call_args[0][0]
            volume_args = [cmd[i + 1] for i, v in enumerate(cmd) if v == '-v']
            dashboards_mount = [v for v in volume_args if '/var/lib/grafana/dashboards' in v]
            assert len(dashboards_mount) == 1, \
                f"Should mount dashboards dir, volumes: {volume_args}"

    def test_start_alertmanager_calls_docker_run(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster, alertmanager_port=9103)
        (tmp_path / 'versions.sh').write_text(
            'PROMETHEUS_VERSION=v3.14.0\nALERT_MANAGER_VERSION=v0.34.1\nGRAFANA_VERSION=13.2.2\n')
        stack.monitoring_dir = str(tmp_path)

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            stack._start_alertmanager()

            mock_run.assert_called_once()
            cmd = mock_run.call_args[0][0]
            assert cmd[0:3] == ['docker', 'run', '-d']
            assert '--net=host' in cmd
            assert '--web.listen-address=127.0.0.1:9103' in cmd
            assert '--cluster.listen-address=' in cmd
            assert 'docker.io/prom/alertmanager:v0.34.1' in cmd

    def test_image_without_checkout_uses_pinned_versions(self, tmp_path):
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = None  # clone failed -> built-in dashboards
        assert stack._image('grafana/grafana', 'GRAFANA_VERSION') == \
            f"docker.io/grafana/grafana:{_PINNED_IMAGE_VERSIONS['GRAFANA_VERSION']}"

    def test_start_raises_on_docker_failure(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        _pin_versions(stack, tmp_path)

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=1, stdout='', stderr='error')
            with pytest.raises(RuntimeError, match="Failed to start Alertmanager"):
                stack._start_alertmanager()


class TestIsRunning:
    """Tests for MonitoringStack.is_running."""

    def test_not_running_when_no_connection(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(cluster)

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(stdout='', returncode=0)
            assert stack.is_running() is False

    def test_running_only_when_all_containers_up(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(cluster)
        names = [stack._container_name(s) for s in ('prometheus', 'grafana', 'alertmanager')]

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(stdout='\n'.join(names) + '\n', returncode=0)
            assert stack.is_running() is True
            # Half-started stack (grafana failed): must be restarted.
            mock_run.return_value = Mock(stdout=names[0] + '\n', returncode=0)
            assert stack.is_running() is False
            # ...but still has containers, so stop paths tear it down.
            assert stack.has_containers() is True
            mock_run.return_value = Mock(stdout='', returncode=0)
            assert stack.has_containers() is False

    def test_relative_monitoring_dir_is_made_absolute(self, tmp_path, monkeypatch):
        (tmp_path / 'mon').mkdir()
        monkeypatch.chdir(tmp_path)
        assert _resolve_monitoring_dir('mon') == str(tmp_path / 'mon')


class TestStartIntegration:
    """Tests for the full MonitoringStack.start() flow."""

    def test_start_creates_configs_and_runs_containers(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        cluster.nodelist.return_value = []

        stack = MonitoringStack(cluster, prometheus_port=9090, grafana_port=3000)
        _pin_versions(stack, tmp_path)
        stack._working_dir = str(tmp_path / 'monitoring')

        with patch('subprocess.run') as mock_run:
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            with patch.object(stack, '_wait_until_ready'):
                stack.start()

                # Should have called docker run 3 times (stop+rm calls too)
                docker_run_calls = [
                    c for c in mock_run.call_args_list
                    if c[0][0][:2] == ['docker', 'run']
                ]
                assert len(docker_run_calls) == 3

        # Verify config files were created
        prometheus_config = tmp_path / 'monitoring' / 'prometheus' / 'prometheus.yml'
        assert prometheus_config.exists()

        grafana_datasource = (tmp_path / 'monitoring' / 'grafana' /
                             'provisioning' / 'datasources' / 'prometheus.yml')
        assert grafana_datasource.exists()


class TestNotifyTopologyChange:
    """Tests for the _notify_topology_change hook on Cluster."""

    def test_hook_updates_targets_when_monitoring_active(self):
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = Mock()
            cluster.monitoring_stack.is_running.return_value = True

            cluster._notify_topology_change()

            cluster.monitoring_stack.update_targets.assert_called_once()

    def test_hook_noop_when_monitoring_disabled(self):
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.monitoring_enabled = False
            cluster.monitoring_stack = Mock()

            cluster._notify_topology_change()

            cluster.monitoring_stack.update_targets.assert_not_called()

    def test_hook_noop_when_no_stack_and_reconnect_fails(self, tmp_path):
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = None
            cluster.get_path = lambda: str(tmp_path)
            (tmp_path / "monitoring").mkdir()

            # Base Cluster._reconnect_monitoring_stack is a no-op,
            # so monitoring_stack stays None — should not raise
            cluster._notify_topology_change()

    def test_hook_reconnects_when_stack_is_none(self, tmp_path):
        """When monitoring_enabled but stack is None (loaded from disk),
        _notify_topology_change should try to reconnect before giving up."""
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = None
            cluster.get_path = lambda: str(tmp_path)
            (tmp_path / "monitoring").mkdir()

            mock_stack = Mock()
            mock_stack.is_running.return_value = True

            def do_reconnect():
                cluster.monitoring_stack = mock_stack

            with patch.object(cluster, '_reconnect_monitoring_stack',
                              side_effect=do_reconnect) as mock_reconnect:
                cluster._notify_topology_change()

            mock_reconnect.assert_called_once()
            mock_stack.update_targets.assert_called_once()

    def test_hook_reconnects_but_stack_not_running(self, tmp_path):
        """Reconnect succeeds but containers aren't running — no update."""
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = None
            cluster.get_path = lambda: str(tmp_path)
            (tmp_path / "monitoring").mkdir()

            mock_stack = Mock()
            mock_stack.is_running.return_value = False

            def do_reconnect():
                cluster.monitoring_stack = mock_stack

            with patch.object(cluster, '_reconnect_monitoring_stack',
                              side_effect=do_reconnect):
                cluster._notify_topology_change()

            mock_stack.update_targets.assert_not_called()

    def test_hook_skips_reconnect_without_monitoring_dir(self, tmp_path):
        """No stack was ever started (e.g. populate): no `ps` probes per added node."""
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = None
            cluster.get_path = lambda: str(tmp_path)
            with patch.object(cluster, '_reconnect_monitoring_stack') as mock_reconnect:
                cluster._notify_topology_change()
            mock_reconnect.assert_not_called()

    def test_hook_noop_when_stack_not_running(self):
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = Mock()
            cluster.monitoring_stack.is_running.return_value = False

            cluster._notify_topology_change()

            cluster.monitoring_stack.update_targets.assert_not_called()

    def test_hook_handles_update_failure(self):
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = Mock()
            cluster.monitoring_stack.is_running.return_value = True
            cluster.monitoring_stack.update_targets.side_effect = RuntimeError("test error")

            # Should not raise, just warn
            cluster._notify_topology_change()


class TestReconnectMonitoringStack:
    """Tests for ScyllaCluster._reconnect_monitoring_stack."""

    def test_reconnects_when_stack_is_none_and_containers_running(self, tmp_path):
        """After loading from disk, monitoring_stack is None but containers
        may still be running. _reconnect_monitoring_stack should find them."""
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = ScyllaCluster(None, None)
            cluster.monitoring_stack = None
            cluster.monitoring_dir = str(tmp_path)
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093
            cluster.monitoring_alertmanager = True
            cluster.get_path = lambda: str(tmp_path)
            (tmp_path / 'monitoring').mkdir()  # a previous start() left it

            with patch.object(MonitoringStack, '__init__', lambda *a, **kw: None):
                with patch.object(MonitoringStack, 'has_containers', return_value=True):
                    cluster._reconnect_monitoring_stack()

            assert cluster.monitoring_stack is not None

    def test_no_reconnect_when_containers_not_running(self, tmp_path):
        """If containers aren't running, stays None."""
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = ScyllaCluster(None, None)
            cluster.monitoring_stack = None
            cluster.monitoring_dir = str(tmp_path)
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093
            cluster.monitoring_alertmanager = True
            cluster.get_path = lambda: str(tmp_path)

            with patch.object(MonitoringStack, '__init__', lambda *a, **kw: None):
                with patch.object(MonitoringStack, 'has_containers', return_value=False):
                    cluster._reconnect_monitoring_stack()

            assert cluster.monitoring_stack is None

    def test_skips_if_already_connected(self):
        """If monitoring_stack is already set and running, don't reconnect."""
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = ScyllaCluster(None, None)
            existing_stack = Mock()
            existing_stack.is_running.return_value = True
            cluster.monitoring_stack = existing_stack

            cluster._reconnect_monitoring_stack()

            assert cluster.monitoring_stack is existing_stack

    def test_stop_calls_reconnect(self, tmp_path):
        """ScyllaCluster.stop() should reconnect and stop orphaned containers."""
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = ScyllaCluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = None
            cluster.monitoring_dir = str(tmp_path)
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093
            cluster._scylla_manager = None
            cluster.skip_manager_server = False
            cluster.nodes = {}

            cluster.get_path = lambda: str(tmp_path)
            (tmp_path / 'monitoring').mkdir()  # a previous start() left it

            mock_stack = Mock()
            mock_stack.is_running.return_value = True

            with patch.object(cluster, '_reconnect_monitoring_stack') as mock_reconnect:
                def do_reconnect():
                    cluster.monitoring_stack = mock_stack
                mock_reconnect.side_effect = do_reconnect

                with patch.object(cluster, 'stop_nodes'):
                    cluster.stop()

                mock_reconnect.assert_called_once()
                mock_stack.stop.assert_called_once()

    def test_stop_keeps_monitoring_when_requested(self, tmp_path):
        """ScyllaCluster.stop(keep_monitoring=True) should NOT stop monitoring containers."""
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = ScyllaCluster(None, None)
            cluster.monitoring_stack = None
            cluster.monitoring_dir = str(tmp_path)
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093
            cluster._scylla_manager = None
            cluster.skip_manager_server = False
            cluster.nodes = {}

            with patch.object(cluster, '_reconnect_monitoring_stack') as mock_reconnect:
                with patch.object(cluster, 'stop_nodes'):
                    cluster.stop(keep_monitoring=True)

                mock_reconnect.assert_not_called()

    def test_stop_without_keep_monitoring_stops_stack(self, tmp_path):
        """ScyllaCluster.stop() without keep_monitoring should stop monitoring (default behavior)."""
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = ScyllaCluster(None, None)
            cluster.monitoring_enabled = True
            cluster.monitoring_stack = None
            cluster.monitoring_dir = str(tmp_path)
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093
            cluster._scylla_manager = None
            cluster.skip_manager_server = False
            cluster.nodes = {}

            cluster.get_path = lambda: str(tmp_path)
            (tmp_path / 'monitoring').mkdir()  # a previous start() left it

            mock_stack = Mock()
            mock_stack.is_running.return_value = True

            with patch.object(cluster, '_reconnect_monitoring_stack') as mock_reconnect:
                def do_reconnect():
                    cluster.monitoring_stack = mock_stack
                mock_reconnect.side_effect = do_reconnect

                with patch.object(cluster, 'stop_nodes'):
                    cluster.stop()

                mock_reconnect.assert_called_once()
                mock_stack.stop.assert_called_once()


class TestClusterRemoveKeepMonitoring:
    """Tests for Cluster.remove(keep_monitoring=...) flag."""

    def _make_cluster(self, tmp_path):
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = ScyllaCluster(None, None)
            cluster.monitoring_stack = None
            cluster.monitoring_enabled = True
            cluster.monitoring_dir = str(tmp_path)
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093
            cluster._scylla_manager = None
            cluster.skip_manager_server = False
            cluster.nodes = {}
            cluster.seeds = []
            cluster.path = str(tmp_path)
            cluster.name = 'test'
            return cluster

    def test_remove_stops_monitoring_by_default(self, tmp_path):
        """cluster.remove() should stop monitoring containers by default."""
        cluster = self._make_cluster(tmp_path)
        os.makedirs(os.path.join(cluster.get_path(), 'monitoring'))  # a previous start() left it

        mock_stack = Mock()
        mock_stack.is_running.return_value = True
        mock_stack.has_containers.side_effect = [True, False]  # gone once stopped

        with patch.object(cluster, '_reconnect_monitoring_stack') as mock_reconnect:
            def do_reconnect():
                cluster.monitoring_stack = mock_stack
            mock_reconnect.side_effect = do_reconnect

            with patch.object(cluster, 'remove_dir_with_retry'):
                cluster.remove()

            mock_reconnect.assert_called_once()
            mock_stack.stop.assert_called_once()

    def test_remove_keeps_monitoring_when_requested(self, tmp_path):
        """cluster.remove(keep_monitoring=True) should NOT stop monitoring containers."""
        cluster = self._make_cluster(tmp_path)

        with patch.object(cluster, '_reconnect_monitoring_stack') as mock_reconnect:
            with patch.object(cluster, 'remove_dir_with_retry'):
                cluster.remove(keep_monitoring=True)

            mock_reconnect.assert_not_called()

    def test_remove_keep_monitoring_preserves_monitoring_dir(self, tmp_path, capsys):
        """Kept containers bind-mount <cluster>/monitoring, which must outlive the cluster dir."""
        cluster = self._make_cluster(tmp_path)
        mon = tmp_path / 'test' / 'monitoring'
        mon.mkdir(parents=True)
        (mon / 'prometheus.yml').write_text('x')

        stack = Mock(monitoring_dir=None)
        stack.rename_containers.return_value = ['ccm-p-kept-1']
        stack._runtime.return_value = 'podman'
        cluster.monitoring_stack = stack

        with patch.object(cluster, '_reconnect_monitoring_stack'):
            cluster.remove(keep_monitoring=True)

        kept = list((tmp_path / '.kept-monitoring').iterdir())
        assert len(kept) == 1 and kept[0].name.startswith('test-')
        assert (kept[0] / 'prometheus.yml').read_text() == 'x'
        assert not (tmp_path / 'test').exists()
        stack.detach_cluster_networks.assert_called_once()
        assert stack.rename_containers.call_args.args[0].startswith('kept-')
        assert 'podman rm -f --depend ccm-p-kept-1' in capsys.readouterr().err

    def test_rename_containers_renames_existing_only(self):
        """A recreated same-named cluster must not find the kept containers by name."""
        stack = MonitoringStack.__new__(MonitoringStack)
        with patch.object(stack, '_running_containers', return_value={'ccm-prometheus'}) as running, \
             patch.object(stack, '_container_name', side_effect=lambda svc: f'ccm-{svc}'), \
             patch.object(stack, '_runtime', return_value='podman'), \
             patch('ccmlib.scylla_monitoring.subprocess.run') as run:
            assert stack.rename_containers('kept-1') == ['ccm-prometheus-kept-1']
        running.assert_called_once_with(include_stopped=True)
        run.assert_called_once()
        assert run.call_args.args[0] == ['podman', 'rename', 'ccm-prometheus', 'ccm-prometheus-kept-1']


class TestPrometheusStaticIp:
    def test_static_ip_below_gateway(self):
        """A dynamic IP could take a not-yet-created node's static address."""
        stack = MonitoringStack.__new__(MonitoringStack)
        stack.cluster = Mock()
        stack.cluster.network_topology.rack_networks = {
            ('dc1', 'RAC1'): {'network_name': 'net1', 'gateway': '10.1.1.254'}}
        stack.cluster.nodelist.return_value = [Mock(**{'address.return_value': '10.1.1.1'})]
        assert stack._static_ip('net1') == '10.1.1.253'
        assert stack._static_ip('other') is None
        # A pre-reservation rack with a node at .253: fall back to a dynamic IP.
        stack.cluster.nodelist.return_value.append(Mock(**{'address.return_value': '10.1.1.253'}))
        assert stack._static_ip('net1') is None


class TestAlertmanagerAndIpv6:
    def _stack(self, tmp_path, networks):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        (tmp_path / 'mon' / 'prometheus' / 'prom_rules').mkdir(parents=True)
        stack = MonitoringStack(cluster, monitoring_dir=str(tmp_path / 'mon'), alertmanager_port=9200)
        stack._working_dir = str(tmp_path / 'monitoring')
        stack._cluster_networks = lambda: networks
        return stack

    def _config(self, stack, tmp_path):
        stack._write_prometheus_config()
        return (tmp_path / 'monitoring' / 'prometheus' / 'prometheus.yml').read_text()

    def test_wires_alertmanager_and_rules(self, tmp_path):
        stack = self._stack(tmp_path, [])
        content = self._config(stack, tmp_path)
        assert '/etc/prometheus/prom_rules/*.yml' in content
        assert "targets: ['127.0.0.1:9200']" in content
        stack.monitoring_dir = None
        stack.start_alertmanager = False
        content = self._config(stack, tmp_path)
        assert 'rule_files' not in content and 'alerting' not in content

    def test_podman_alertmanager_shares_prometheus_netns(self, tmp_path):
        """A bridged Prometheus can't reach the host's loopback, so Alertmanager joins its netns."""
        stack = self._stack(tmp_path, ['net1'])
        stack._static_ip = lambda network: None
        stack._is_podman = lambda: True
        assert "targets: ['127.0.0.1:9200']" in self._config(stack, tmp_path)
        with patch('ccmlib.scylla_monitoring.subprocess.run') as run:
            run.return_value.returncode = 0
            stack._start_prometheus('t', 'd')
            stack._start_alertmanager()
        prom, am = (c.args[0] for c in run.call_args_list)
        assert '127.0.0.1:9200:9200' in prom
        assert f'--network=container:{stack._container_name("prometheus")}' in am
        assert '--web.listen-address=0.0.0.0:9200' in am

    def test_is_port_available_ipv6(self):
        try:
            s = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            s.bind(('::1', 0))
        except OSError:
            pytest.skip('no IPv6 loopback')
        with s:
            port = s.getsockname()[1]
            assert _is_port_available(port, '::1') is False
        assert _is_port_available(port, '::1') is True

    def test_ipv6_bind_is_bracketed(self):
        stack = MonitoringStack.__new__(MonitoringStack)
        stack.bind_address = '::1'
        assert stack._dial_host() == '[::1]'


class TestClusterAddHook:
    """Test that Cluster.add() calls _notify_topology_change."""

    def test_add_calls_notify(self):
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.nodes = {}
            cluster.seeds = []
            cluster._config_options = {}
            cluster._dse_config_options = {}
            cluster._Cluster__log_level = "INFO"
            cluster.path = '/tmp'
            cluster.name = 'test'
            cluster._Cluster__install_dir = '/fake'
            cluster.partitioner = None
            cluster.use_vnodes = False
            cluster.id = 0
            cluster.ipprefix = None
            cluster.snitch = 'org.apache.cassandra.locator.PropertyFileSnitch'
            cluster._debug = []
            cluster._trace = []
            cluster.monitoring_enabled = False
            cluster.monitoring_stack = None
            cluster.monitoring_dir = None
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093

            node = Mock()
            node.name = 'node1'
            node.data_center = None
            node.rack = None

            with patch.object(cluster, '_update_config'):
                with patch.object(cluster, '_notify_topology_change') as mock_notify:
                    cluster.add(node, is_seed=False)
                    mock_notify.assert_called_once()


class TestClusterRemoveHook:
    """Test Cluster.remove() of a single node that lacks _cleanup_workdir_symlink."""

    def test_remove_node_does_not_stop_cluster(self):
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.seeds = []
            cluster.path = '/tmp'
            cluster.name = 'test'
            cluster._Cluster__install_dir = '/fake'
            cluster.partitioner = None
            cluster._config_options = {}
            cluster._dse_config_options = {}
            cluster._Cluster__log_level = "INFO"
            cluster.use_vnodes = False
            cluster.id = 0
            cluster.ipprefix = None
            cluster.monitoring_enabled = False
            cluster.monitoring_stack = None
            cluster.monitoring_dir = None
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093

            node = Mock(spec=['name', 'stop', 'get_path'])
            node.name = 'node1'
            cluster.nodes = {'node1': node}

            with patch.object(cluster, '_update_config'), \
                    patch.object(cluster, 'stop') as mock_stop, \
                    patch.object(cluster, 'remove_dir_with_retry'):
                cluster.remove(node)
                node.stop.assert_called_once()
                mock_stop.assert_not_called()


class TestAddNodeTargetsIntegration:
    """End-to-end tests: adding/starting nodes updates the targets file correctly.

    These verify the full flow from cluster.add() / node status change through
    _notify_topology_change() to the actual scylla_servers.yml content on disk.
    """

    def _make_cluster_with_monitoring(self, tmp_path, initial_nodes):
        """Create a cluster with monitoring enabled and an initial set of UP nodes.

        initial_nodes: list of (name, address, data_center) tuples.
        Returns (cluster, stack, targets_file_path).
        """
        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.nodes = {}
            cluster.seeds = []
            cluster._config_options = {}
            cluster._dse_config_options = {}
            cluster._Cluster__log_level = "INFO"
            cluster.path = str(tmp_path)
            cluster.name = 'test'
            cluster._Cluster__install_dir = '/fake'
            cluster.partitioner = None
            cluster.use_vnodes = False
            cluster.id = 0
            cluster.ipprefix = None
            cluster.snitch = 'org.apache.cassandra.locator.PropertyFileSnitch'
            cluster._debug = []
            cluster._trace = []
            cluster.monitoring_enabled = True
            cluster.monitoring_dir = None
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093

            for name, addr, dc in initial_nodes:
                node = Mock()
                node.name = name
                node.address.return_value = addr
                node.get_config_options.return_value = {}
                node.status = Status.UP
                node.is_running.return_value = True
                node.data_center = dc
                cluster.nodes[name] = node

            cluster.nodelist = lambda: [cluster.nodes[n] for n in cluster.nodes]

            stack = MonitoringStack(cluster)
            stack._working_dir = str(tmp_path / 'monitoring')
            cluster.monitoring_stack = stack

            # Write initial targets
            stack.update_targets()

            targets_file = tmp_path / 'monitoring' / 'prometheus' / 'targets' / 'scylla_servers.yml'
            return cluster, stack, targets_file

    def _read_targets(self, targets_file):
        with open(targets_file) as f:
            return json.load(f)

    def _all_target_addresses(self, targets_data):
        """Flatten all target addresses from the targets YAML structure."""
        addrs = set()
        for entry in targets_data:
            addrs.update(t.rsplit(':', 1)[0] for t in entry['targets'])
        return addrs

    def test_added_uninitialized_node_not_in_targets(self, tmp_path):
        """After cluster.add(), node is UNINITIALIZED and must NOT appear in targets."""
        cluster, stack, targets_file = self._make_cluster_with_monitoring(tmp_path, [
            ('node1', '127.0.0.1', 'dc1'),
            ('node2', '127.0.0.2', 'dc1'),
            ('node3', '127.0.0.3', 'dc1'),
        ])

        # Add node4 — it starts as UNINITIALIZED
        node4 = Mock()
        node4.name = 'node4'
        node4.address.return_value = '127.0.0.4'
        node4.get_config_options.return_value = {}
        node4.status = Status.UNINITIALIZED
        node4.is_running.return_value = False
        node4.data_center = 'dc1'
        node4.rack = 'RAC1'
        cluster.nodes['node4'] = node4

        # Simulate what _notify_topology_change does
        stack.update_targets()

        targets = self._read_targets(targets_file)
        addrs = self._all_target_addresses(targets)
        assert '127.0.0.4' not in addrs
        assert addrs == {'127.0.0.1', '127.0.0.2', '127.0.0.3'}

    def test_started_node_appears_in_targets(self, tmp_path):
        """After node starts (status → UP), it MUST appear in targets."""
        cluster, stack, targets_file = self._make_cluster_with_monitoring(tmp_path, [
            ('node1', '127.0.0.1', 'dc1'),
            ('node2', '127.0.0.2', 'dc1'),
            ('node3', '127.0.0.3', 'dc1'),
        ])

        # Add node4 as UNINITIALIZED, then start it (status → UP)
        node4 = Mock()
        node4.name = 'node4'
        node4.address.return_value = '127.0.0.4'
        node4.get_config_options.return_value = {}
        node4.status = Status.UNINITIALIZED
        node4.is_running.return_value = False
        node4.data_center = 'dc1'
        node4.rack = 'RAC1'
        cluster.nodes['node4'] = node4

        # Simulate node start: status changes to UP
        node4.status = Status.UP
        node4.is_running.return_value = True
        stack.update_targets()

        targets = self._read_targets(targets_file)
        addrs = self._all_target_addresses(targets)
        assert '127.0.0.4' in addrs
        assert addrs == {'127.0.0.1', '127.0.0.2', '127.0.0.3', '127.0.0.4'}

    def test_add_multiple_nodes_all_appear_after_start(self, tmp_path):
        """Adding 3 new nodes and starting them all updates targets correctly."""
        cluster, stack, targets_file = self._make_cluster_with_monitoring(tmp_path, [
            ('node1', '127.0.0.1', 'dc1'),
            ('node2', '127.0.0.2', 'dc1'),
            ('node3', '127.0.0.3', 'dc1'),
        ])

        # Add nodes 4, 5, 6 — all start as UNINITIALIZED
        for i in (4, 5, 6):
            node = Mock()
            node.name = f'node{i}'
            node.address.return_value = f'127.0.0.{i}'
            node.get_config_options.return_value = {}
            node.status = Status.UNINITIALIZED
            node.is_running.return_value = False
            node.data_center = 'dc1'
            node.rack = f'RAC{((i - 1) % 3) + 1}'
            cluster.nodes[f'node{i}'] = node

        stack.update_targets()
        addrs = self._all_target_addresses(self._read_targets(targets_file))
        assert addrs == {'127.0.0.1', '127.0.0.2', '127.0.0.3'}, \
            "UNINITIALIZED nodes must not appear in targets"

        # Start all new nodes
        for i in (4, 5, 6):
            cluster.nodes[f'node{i}'].status = Status.UP
            cluster.nodes[f'node{i}'].is_running.return_value = True

        stack.update_targets()
        addrs = self._all_target_addresses(self._read_targets(targets_file))
        assert addrs == {f'127.0.0.{i}' for i in range(1, 7)}, \
            "All 6 started nodes must appear in targets"

    def test_add_node_different_dc(self, tmp_path):
        """Adding a node to a different DC creates a new target group."""
        cluster, stack, targets_file = self._make_cluster_with_monitoring(tmp_path, [
            ('node1', '127.0.0.1', 'dc1'),
            ('node2', '127.0.0.2', 'dc1'),
            ('node3', '127.0.0.3', 'dc1'),
        ])

        node4 = Mock()
        node4.name = 'node4'
        node4.address.return_value = '127.0.0.4'
        node4.get_config_options.return_value = {}
        node4.status = Status.UP
        node4.is_running.return_value = True
        node4.data_center = 'dc2'
        node4.rack = 'RAC1'
        cluster.nodes['node4'] = node4

        stack.update_targets()

        targets = self._read_targets(targets_file)
        dc_map = {t['labels']['dc']: set(t['targets']) for t in targets}
        assert dc_map == {
            'dc1': {'127.0.0.1:9180', '127.0.0.2:9180', '127.0.0.3:9180'},
            'dc2': {'127.0.0.4:9180'},
        }

    def test_decommission_drops_node_from_targets(self, tmp_path):
        """Decommissioned nodes are removed from targets."""
        cluster, stack, targets_file = self._make_cluster_with_monitoring(tmp_path, [
            ('node1', '127.0.0.1', 'dc1'),
            ('node2', '127.0.0.2', 'dc1'),
            ('node3', '127.0.0.3', 'dc1'),
        ])

        cluster.nodes['node3'].status = Status.DECOMMISSIONED
        stack.update_targets()

        addrs = self._all_target_addresses(self._read_targets(targets_file))
        assert '127.0.0.3' not in addrs

    def test_remove_decommissioned_node_removes_from_targets(self, tmp_path):
        """After removing a decommissioned node from the cluster, targets shrink."""
        cluster, stack, targets_file = self._make_cluster_with_monitoring(tmp_path, [
            ('node1', '127.0.0.1', 'dc1'),
            ('node2', '127.0.0.2', 'dc1'),
            ('node3', '127.0.0.3', 'dc1'),
        ])

        # Decommission and remove node3
        del cluster.nodes['node3']
        stack.update_targets()

        addrs = self._all_target_addresses(self._read_targets(targets_file))
        assert addrs == {'127.0.0.1', '127.0.0.2'}

    def test_full_node_replacement_flow(self, tmp_path):
        """Simulate the full 8.5 flow: add 3 new nodes, decommission original 3.

        Targets should transition from {1,2,3} → {1,2,3,4,5,6} → {4,5,6}.
        """
        cluster, stack, targets_file = self._make_cluster_with_monitoring(tmp_path, [
            ('node1', '127.0.0.1', 'dc1'),
            ('node2', '127.0.0.2', 'dc1'),
            ('node3', '127.0.0.3', 'dc1'),
        ])

        # Stage 4a: add 3 new nodes, start them
        for i in (4, 5, 6):
            node = Mock()
            node.name = f'node{i}'
            node.address.return_value = f'127.0.0.{i}'
            node.get_config_options.return_value = {}
            node.status = Status.UP
            node.is_running.return_value = True
            node.data_center = 'dc1'
            cluster.nodes[f'node{i}'] = node

        stack.update_targets()
        addrs = self._all_target_addresses(self._read_targets(targets_file))
        assert addrs == {f'127.0.0.{i}' for i in range(1, 7)}

        # Stage 4c: decommission original nodes one by one
        for i in (3, 2, 1):
            cluster.nodes[f'node{i}'].status = Status.DECOMMISSIONED
            stack.update_targets()
            # Decommissioned nodes leave the targets
            assert f'127.0.0.{i}' not in self._all_target_addresses(
                self._read_targets(targets_file))

        # After removal of decommissioned nodes
        for i in (3, 2, 1):
            del cluster.nodes[f'node{i}']

        stack.update_targets()
        addrs = self._all_target_addresses(self._read_targets(targets_file))
        assert addrs == {'127.0.0.4', '127.0.0.5', '127.0.0.6'}


class TestConfigPersistence:
    """Test that monitoring fields are persisted in cluster.conf."""

    def test_update_config_includes_monitoring_fields(self, tmp_path):
        cluster_dir = tmp_path / 'test'
        cluster_dir.mkdir()

        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.name = 'test'
            cluster.path = str(tmp_path)
            cluster.nodes = {}
            cluster.seeds = []
            cluster.partitioner = None
            cluster._Cluster__install_dir = '/fake'
            cluster._config_options = {}
            cluster._dse_config_options = {}
            cluster._Cluster__log_level = "INFO"
            cluster.use_vnodes = False
            cluster.id = 0
            cluster.ipprefix = None
            cluster.monitoring_enabled = True
            cluster.monitoring_dir = '/some/monitoring/dir'
            cluster.grafana_port = 3001
            cluster.prometheus_port = 9091
            cluster.alertmanager_port = 9094
            cluster.monitoring_alertmanager = False

            cluster._update_config()

            from ruamel.yaml import YAML
            conf_file = cluster_dir / 'cluster.conf'
            with open(conf_file) as f:
                data = YAML().load(f)

            assert data['monitoring_enabled'] is True
            assert data['monitoring_dir'] == '/some/monitoring/dir'
            assert data['grafana_port'] == 3001
            assert data['prometheus_port'] == 9091
            assert data['alertmanager_port'] == 9094
            assert data['monitoring_alertmanager'] is False

    def test_update_config_default_monitoring_fields(self, tmp_path):
        cluster_dir = tmp_path / 'test'
        cluster_dir.mkdir()

        with patch.object(Cluster, '__init__', lambda x, *args, **kwargs: None):
            cluster = Cluster(None, None)
            cluster.name = 'test'
            cluster.path = str(tmp_path)
            cluster.nodes = {}
            cluster.seeds = []
            cluster.partitioner = None
            cluster._Cluster__install_dir = '/fake'
            cluster._config_options = {}
            cluster._dse_config_options = {}
            cluster._Cluster__log_level = "INFO"
            cluster.use_vnodes = False
            cluster.id = 0
            cluster.ipprefix = None
            cluster.monitoring_enabled = False
            cluster.monitoring_dir = None
            cluster.grafana_port = 3000
            cluster.prometheus_port = 9090
            cluster.alertmanager_port = 9093
            cluster.monitoring_alertmanager = True

            cluster._update_config()

            from ruamel.yaml import YAML
            conf_file = cluster_dir / 'cluster.conf'
            with open(conf_file) as f:
                data = YAML().load(f)

            assert data['monitoring_enabled'] is False
            assert data['monitoring_dir'] is None
            assert data['grafana_port'] == 3000

    @pytest.mark.parametrize('cls_name', ['ScyllaDockerCluster', 'ScyllaPodmanCluster'])
    def test_container_cluster_writers_keep_monitoring_fields(self, tmp_path, cls_name):
        """Docker/podman override _update_config; `create --monitoring` must survive the next load."""
        from ccmlib.scylla_docker_cluster import ScyllaDockerCluster
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster
        from ruamel.yaml import YAML
        cls = {'ScyllaDockerCluster': ScyllaDockerCluster, 'ScyllaPodmanCluster': ScyllaPodmanCluster}[cls_name]
        (tmp_path / 'test').mkdir()
        cluster = object.__new__(cls)
        cluster.__dict__.update(
            name='test', path=str(tmp_path), nodes={}, seeds=[], partitioner=None, _config_options={},
            _dse_config_options={}, use_vnodes=False, id=0, ipprefix=None, docker_image='img',
            podman_image='img', container_runtime=None, cluster_network=None, pinning=False,
            inter_rack_delay_ms=1, inter_dc_delay_ms=50, packet_loss_percent=0.0, network_topology=None,
            monitoring_enabled=True, monitoring_dir='/mon', grafana_port=3011,
            prometheus_port=9101, alertmanager_port=9104, monitoring_alertmanager=False, loader_set=None,
        )
        cluster._update_config()
        with open(tmp_path / 'test' / 'cluster.conf') as f:
            data = YAML().load(f)
        assert (data['monitoring_enabled'], data['monitoring_dir'], data['grafana_port'],
                data['prometheus_port'], data['alertmanager_port'], data['monitoring_alertmanager']) == \
            (True, '/mon', 3011, 9101, 9104, False)


class TestMonitoringStackPorts:
    """Tests for MonitoringStack port configuration."""

    def test_default_ports(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(cluster)
        assert stack.grafana_port == 3000
        assert stack.prometheus_port == 9090
        assert stack.alertmanager_port == 9093

    def test_custom_ports(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(
            cluster,
            grafana_port=3001, prometheus_port=9091, alertmanager_port=9094
        )
        assert stack.grafana_port == 3001
        assert stack.prometheus_port == 9091
        assert stack.alertmanager_port == 9094

    def test_urls_use_configured_ports(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(
            cluster,
            grafana_port=4000, prometheus_port=9100
        )
        assert stack.grafana_url() == 'http://127.0.0.1:4000'
        assert stack.prometheus_url() == 'http://127.0.0.1:9100'

    def test_default_addresses(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(cluster)
        assert stack.grafana_address() == ('127.0.0.1', 3000)
        assert stack.prometheus_address() == ('127.0.0.1', 9090)

    def test_custom_addresses(self):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'
        stack = MonitoringStack(
            cluster,
            grafana_port=4000, prometheus_port=9100
        )
        assert stack.grafana_address() == ('127.0.0.1', 4000)
        assert stack.prometheus_address() == ('127.0.0.1', 9100)


def _free_ports(n):
    """Return n free ports at least 10 apart, so port bumping can't collide."""
    ports = []
    while len(ports) < n:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(('127.0.0.1', 0))
            port = s.getsockname()[1]
        if all(abs(port - p) >= 10 for p in ports):
            ports.append(port)
    return ports


class TestPortAvailability:
    """Tests for port sniffing and auto-selection."""

    def test_is_port_available_free_port(self):
        assert _is_port_available(0) is True  # OS picks a free port

    def test_is_port_available_occupied_port(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(('127.0.0.1', 0))
            port = s.getsockname()[1]
            assert _is_port_available(port) is False

    def test_is_port_available_ignores_time_wait(self):
        # A just-stopped server leaves TIME_WAIT sockets; it can rebind, so must we.
        with socket.socket() as srv:
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(('127.0.0.1', 0))
            srv.listen()
            port = srv.getsockname()[1]
            with socket.create_connection(('127.0.0.1', port)) as cli:
                conn, _ = srv.accept()
                conn.close()  # server closes first -> server-side TIME_WAIT
                cli.recv(1)
        assert _is_port_available(port) is True

    def test_find_available_port_returns_start_when_free(self):
        # Find a free port first, then confirm _find_available_port returns it
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(('127.0.0.1', 0))
            port = s.getsockname()[1]
        # Now the port is free again
        assert _find_available_port(port) == port

    def test_find_available_port_skips_occupied(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(('127.0.0.1', 0))
            occupied = s.getsockname()[1]
            result = _find_available_port(occupied)
            assert result > occupied

    def test_find_available_port_raises_on_exhaustion(self):
        with pytest.raises(RuntimeError, match="Could not find a free port"):
            with patch('ccmlib.scylla_monitoring._is_port_available',
                       return_value=False):
                _find_available_port(3000, max_attempts=5)

    def test_find_available_port_stops_at_65535(self):
        with patch('ccmlib.scylla_monitoring._is_port_available', return_value=False) as avail, \
                pytest.raises(RuntimeError, match='65530-65535'):
            _find_available_port(65530)
        assert avail.call_count == 6

    def test_resolve_ports_bumps_occupied(self):
        """_resolve_ports should find next free port and update cluster."""
        # Grab a port by binding, keep it held so it's occupied
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(('127.0.0.1', 0))
            occupied = s.getsockname()[1]
            while True:
                prom, alert = _free_ports(2)
                if abs(prom - occupied) >= 10 and abs(alert - occupied) >= 10:
                    break

            cluster = Mock()
            cluster.name = 'test'
            cluster.get_path.return_value = '/tmp/test'
            cluster.grafana_port = occupied
            cluster.prometheus_port = prom
            cluster.alertmanager_port = alert

            stack = MonitoringStack(cluster,
                                    grafana_port=occupied,
                                    prometheus_port=prom,
                                    alertmanager_port=alert)

            stack._resolve_ports()

        assert stack.grafana_port != occupied
        assert stack.grafana_port > occupied
        assert cluster.grafana_port == stack.grafana_port

    def test_resolve_ports_keeps_free_ports(self):
        """If all ports are already free, nothing changes."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = '/tmp/test'

        graf, prom, alert = _free_ports(3)
        stack = MonitoringStack(cluster,
                                grafana_port=graf,
                                prometheus_port=prom,
                                alertmanager_port=alert)

        stack._resolve_ports()
        assert stack.grafana_port == graf
        assert stack.prometheus_port == prom
        assert stack.alertmanager_port == alert


class TestCCMMonitoringEnvVar:
    """Tests for CCM_MONITORING environment variable.

    The env var is only checked at cluster creation time (in ClusterCreateCmd)
    and acts as a default for --monitoring. Once persisted to cluster.conf,
    the env var is no longer consulted.
    """

    def _create_scylla_cluster(self, tmp_path):
        """Create a ScyllaCluster with minimal setup."""
        from ccmlib.scylla_cluster import ScyllaCluster
        install_dir = tmp_path / 'install'
        install_dir.mkdir(exist_ok=True)
        with patch('ccmlib.common.validate_install_dir'):
            with patch('ccmlib.common.scylla_extract_install_dir_and_mode',
                       return_value=(str(install_dir), 'release')):
                with patch.object(Cluster, '_Cluster__get_version_from_build', return_value='5.4'):
                    with patch.object(ScyllaCluster, '_update_config'):
                        cluster = ScyllaCluster(
                            str(tmp_path), 'test',
                            install_dir=str(install_dir))
        return cluster

    def test_init_does_not_read_env_var(self, tmp_path, monkeypatch):
        """ScyllaCluster.__init__ no longer reads CCM_MONITORING.

        The env var is only handled at cluster creation time (CLI layer),
        so constructing a ScyllaCluster with the env var set should NOT
        enable monitoring — it defaults to False from the base class.
        """
        monkeypatch.setenv('CCM_MONITORING', '1')
        cluster = self._create_scylla_cluster(tmp_path)
        assert cluster.monitoring_enabled is False

    def test_env_var_not_set_keeps_default(self, tmp_path, monkeypatch):
        monkeypatch.delenv('CCM_MONITORING', raising=False)
        cluster = self._create_scylla_cluster(tmp_path)
        assert cluster.monitoring_enabled is False

    @pytest.mark.parametrize('value, enabled', [
        ('1', True), ('yes', True), ('', False), ('0', False), ('false', False), ('OFF', False)])
    def test_cluster_create_env_var(self, monkeypatch, value, enabled):
        from ccmlib.cmds.cluster_cmds import _env_enables_monitoring
        monkeypatch.setenv('CCM_MONITORING', value)
        assert _env_enables_monitoring() is enabled


class TestMonitoringPodmanRuntimeAndPortPersistence:
    def test_runtime_follows_cluster_container_client(self):
        cluster = Mock()
        cluster.get_path.return_value = '/tmp/x'
        cluster.get_container_client.return_value.runtime_name = 'podman'
        assert MonitoringStack(cluster)._runtime() == 'podman'

    def test_resolved_ports_are_persisted_only_when_changed(self):
        cluster = Mock()
        cluster.get_path.return_value = '/tmp/x'
        cluster.grafana_port, cluster.prometheus_port, cluster.alertmanager_port = 3000, 9100, 9093
        stack = MonitoringStack(cluster, prometheus_port=9100)
        with patch('ccmlib.scylla_monitoring._find_available_port', side_effect=lambda p, exclude, host: p):
            stack._resolve_ports()
        cluster._update_config.assert_not_called()
        with patch('ccmlib.scylla_monitoring._find_available_port', side_effect=lambda p, exclude, host: p + 1):
            stack._resolve_ports()
        cluster._update_config.assert_called_once()

    def test_explicit_ports_are_persisted(self):
        cluster = Mock()
        cluster.get_path.return_value = '/tmp/x'
        cluster.grafana_port, cluster.prometheus_port, cluster.alertmanager_port = 3000, 9090, 9093
        stack = MonitoringStack(cluster, grafana_port=4000)  # e.g. `ccm monitoring start --grafana-port 4000`
        with patch('ccmlib.scylla_monitoring._is_port_available', return_value=True):
            stack._resolve_ports()
        assert cluster.grafana_port == 4000
        cluster._update_config.assert_called_once()

    def test_services_never_share_a_port(self):
        cluster = Mock()
        cluster.get_path.return_value = '/tmp/x'
        stack = MonitoringStack(cluster, grafana_port=9093, prometheus_port=9090, alertmanager_port=9093)
        with patch('ccmlib.scylla_monitoring._is_port_available', return_value=True):
            stack._resolve_ports()
        assert len({stack.grafana_port, stack.prometheus_port, stack.alertmanager_port}) == 3

    def test_runtime_is_podman_for_podman_clusters(self):
        cluster = Mock(spec=['get_path', 'name', 'is_podman'])
        cluster.get_path.return_value = '/tmp/x'
        cluster.is_podman.return_value = True
        assert MonitoringStack(cluster)._runtime() == 'podman'


class TestDashboardVersion:
    def test_uses_major_minor_of_cluster_version(self):
        assert _dashboard_version(Mock(version=lambda: '2026.1.0~rc1', docker_image=None)) == '2026.1'

    def test_container_cluster_uses_master(self):
        # Container clusters report a hardcoded '3.0', not the image's version.
        assert _dashboard_version(Mock(version=lambda: '3.0', docker_image='scylladb/scylla:2026.1')) == 'master'

    def test_falls_back_to_master(self):
        assert _dashboard_version(Mock(version=lambda: 'unstable')) == 'master'

    def test_falls_back_on_error(self):
        def boom():
            raise RuntimeError
        assert _dashboard_version(Mock(version=boom)) == 'master'


class TestBindAddress:
    def test_env_override(self, monkeypatch):
        monkeypatch.setenv('CCM_MONITORING_BIND_ADDRESS', '0.0.0.0')
        cluster = Mock()
        cluster.get_path.return_value = '/tmp/x'
        assert MonitoringStack(cluster).bind_address == '0.0.0.0'
        assert MonitoringStack(cluster).prometheus_url() == 'http://127.0.0.1:9090'

    def test_clients_dial_specific_bind_address(self):
        cluster = Mock()
        cluster.get_path.return_value = '/tmp/x'
        stack = MonitoringStack(cluster, bind_address='10.1.2.3')
        assert stack.grafana_url() == 'http://10.1.2.3:3000'


class TestStartSuspendsNotifications:
    def test_notifications_suspended_during_start_nodes_and_sent_once(self, tmp_path):
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *a, **k: None):
            cluster = ScyllaCluster(None, None)
            cluster._scylla_manager = None
            cluster.skip_manager_server = False
            cluster.monitoring_enabled = True
            seen = []
            cluster.start_nodes = lambda **kw: seen.append(cluster._notify_suspended) or []
            cluster._ensure_monitoring_started = lambda: None
            cluster._reconnect_monitoring_stack = Mock()
            cluster.monitoring_stack = None
            cluster.get_path = lambda: str(tmp_path)
            (tmp_path / "monitoring").mkdir()
            cluster.start()
        assert seen == [True]
        assert cluster._notify_suspended is False
        cluster._reconnect_monitoring_stack.assert_called_once()


class TestReviewFixesRound4:
    def test_targets_use_node_prometheus_port_and_bracket_ipv6(self):
        cluster = Mock()
        cluster.name = 'c'
        cluster.get_path.return_value = '/tmp/x'
        cluster._config_options = {'prometheus_port': 9200}
        nodes = []
        for addr, opts in (('::1', {}), ('127.0.0.2', {'prometheus_port': 9300})):
            node = Mock(status=Status.UP, data_center='dc1')
            node.address.return_value = addr
            node.get_config_options.return_value = opts
            nodes.append(node)
        cluster.nodelist.return_value = nodes
        targets = MonitoringStack(cluster)._generate_targets_yaml()
        assert targets[0]['targets'] == ['[::1]:9200', '127.0.0.2:9300']

    @pytest.mark.parametrize('bind,env,role', [('127.0.0.1', None, 'Viewer'), ('::1', None, 'Viewer'),
                                               ('0.0.0.0', None, 'Viewer'), ('127.0.0.1', 'Admin', 'Admin')])
    def test_grafana_anonymous_role_is_viewer_unless_opted_in(self, tmp_path, monkeypatch, bind, env, role):
        if env:
            monkeypatch.setenv('CCM_MONITORING_GRAFANA_ANON_ROLE', env)
        else:
            monkeypatch.delenv('CCM_MONITORING_GRAFANA_ANON_ROLE', raising=False)
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster, bind_address=bind)
        _pin_versions(stack, tmp_path)
        stack._working_dir = str(tmp_path / 'monitoring')
        with patch('subprocess.run') as mock_run, patch.object(stack, '_is_podman', return_value=False):
            mock_run.return_value = Mock(returncode=0, stdout='', stderr='')
            stack._start_grafana()
        assert f'GF_AUTH_ANONYMOUS_ORG_ROLE={role}' in mock_run.call_args[0][0]
        # No admin/admin login that would bypass the anonymous role.
        assert 'GF_AUTH_DISABLE_LOGIN_FORM=true' in mock_run.call_args[0][0]
        assert 'GF_AUTH_BASIC_ENABLED=false' in mock_run.call_args[0][0]

    def test_missing_monitoring_dir_option_is_rejected(self, tmp_path):
        from optparse import OptionParser, Values
        from ccmlib.cmds.cluster_cmds import _validate_monitoring_dir
        _validate_monitoring_dir(OptionParser(), Values({'monitoring_dir': str(tmp_path)}))
        with pytest.raises(SystemExit):
            _validate_monitoring_dir(OptionParser(), Values({'monitoring_dir': str(tmp_path / 'missing')}))

    @pytest.mark.parametrize('port,ok', [(None, True), (3000, True), (0, False), (70000, False)])
    def test_monitoring_port_options_are_validated(self, port, ok):
        from optparse import OptionParser, Values
        from ccmlib.cmds.cluster_cmds import _validate_monitoring_dir
        options = Values({'monitoring_dir': None, 'grafana_port': port})
        if ok:
            _validate_monitoring_dir(OptionParser(), options)
        else:
            with pytest.raises(SystemExit):
                _validate_monitoring_dir(OptionParser(), options)

    @pytest.mark.parametrize('wait,notified', [(True, True), (False, False)])
    def test_node_stop_notifies_only_after_waiting(self, wait, notified):
        from ccmlib.scylla_node import ScyllaNode
        node = ScyllaNode.__new__(ScyllaNode)
        node.cluster = Mock()
        node.is_running = lambda: True
        node.do_stop = Mock()
        node.wait_until_stopped = Mock()
        node.stop(wait=wait)
        assert node.cluster._notify_topology_change.called is notified

    def test_ensure_monitoring_started_skipped_while_suspended(self):
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *a, **k: None):
            cluster = ScyllaCluster(None, None)
        cluster.monitoring_enabled = True
        cluster._notify_suspended = True
        cluster._reconnect_monitoring_stack = Mock()
        cluster._ensure_monitoring_started()
        cluster._reconnect_monitoring_stack.assert_not_called()

    def test_dse_stop_accepts_remove_kwargs(self):
        from ccmlib.dse_cluster import DseCluster
        cluster = DseCluster.__new__(DseCluster)
        cluster.stop_opscenter = Mock()
        with patch.object(Cluster, 'stop', return_value=[]) as base_stop:
            cluster.stop(gently=False, wait_other_notice=True, other_nodes=['n'], wait_seconds=5)
        assert base_stop.call_args.kwargs['other_nodes'] == ['n']
        assert base_stop.call_args.kwargs['wait_seconds'] == 5

    @staticmethod
    def _monitored_cluster(tmp_path):
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *a, **k: None):
            cluster = ScyllaCluster(None, None)
        cluster.monitoring_enabled = True
        cluster.monitoring_stack = None
        cluster.monitoring_dir = None
        cluster.grafana_port, cluster.prometheus_port, cluster.alertmanager_port = 3000, 9090, 9093
        cluster.monitoring_alertmanager = True
        cluster._reconnect_monitoring_stack = Mock()
        cluster.get_path = lambda: str(tmp_path)
        return cluster

    def test_failed_monitoring_start_not_retried_by_node_start(self, tmp_path):
        with patch('ccmlib.scylla_cluster.MonitoringStack') as stack_cls:
            stack_cls.START_FAILED_MARKER = MonitoringStack.START_FAILED_MARKER
            stack_cls.return_value.start.side_effect = RuntimeError('boom')
            stack_cls.return_value.is_running.return_value = False
            self._monitored_cluster(tmp_path)._ensure_monitoring_started(retry_failed=False)
            # A later ccm process (new cluster object) sees the persisted failure.
            self._monitored_cluster(tmp_path)._ensure_monitoring_started(retry_failed=False)
            assert stack_cls.return_value.start.call_count == 1
            marker = tmp_path / 'monitoring' / '.start-failed'
            old = time.time() - 601
            os.utime(marker, (old, old))  # the retry window has passed
            self._monitored_cluster(tmp_path)._ensure_monitoring_started(retry_failed=False)
            assert stack_cls.return_value.start.call_count == 2
            self._monitored_cluster(tmp_path)._ensure_monitoring_started()  # cluster start retries
            assert stack_cls.return_value.start.call_count == 3

    def test_start_rechecks_under_lock(self, tmp_path):
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack._start = Mock()
        stack.is_running = Mock(return_value=True)  # another process started it while we waited
        with patch('ccmlib.scylla_monitoring.fcntl.flock') as flock:
            stack.start()
        flock.assert_called_once()
        stack._start.assert_not_called()
        stack.is_running.return_value = False
        stack.start()
        stack._start.assert_called_once()

    def test_successful_start_clears_failure_marker(self, tmp_path):
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = str(tmp_path)
        for name in ('_stop_containers', '_prepare_start', '_resolve_ports', 'update_targets', '_write_prometheus_config',
                     '_write_grafana_provisioning', '_start_prometheus', '_start_grafana',
                     '_start_alertmanager', '_wait_until_ready'):
            setattr(stack, name, Mock())
        stack.is_running = Mock(return_value=False)
        (tmp_path / 'monitoring').mkdir()
        (tmp_path / 'monitoring' / '.start-failed').touch()
        stack.start()
        assert not (tmp_path / 'monitoring' / '.start-failed').exists()
        stack.start()  # no marker: still fine

    def test_targets_skip_nodes_with_metrics_disabled(self):
        cluster = Mock()
        cluster.name = 'c'
        cluster.get_path.return_value = '/tmp/x'
        cluster._config_options = {}
        nodes = []
        for addr, opts in (('127.0.0.1', {'prometheus_port': 0}), ('127.0.0.2', {'prometheus_port': None})):
            node = Mock(status=Status.UP, data_center='dc1')
            node.address.return_value = addr
            node.get_config_options.return_value = opts
            nodes.append(node)
        cluster.nodelist.return_value = nodes
        assert MonitoringStack(cluster)._generate_targets_yaml()[0]['targets'] == ['127.0.0.2:9180']

    def test_kept_dir_and_containers_share_timestamp(self, tmp_path):
        cluster = Cluster.__new__(Cluster)
        cluster.name = 'c1'
        cluster.get_path = lambda: str(tmp_path / 'c1')
        (tmp_path / 'c1' / 'monitoring').mkdir(parents=True)
        stack = Mock(monitoring_dir=None, **{'_runtime.return_value': 'docker'})
        stack.rename_containers.side_effect = lambda suffix: [f'ccm-x-{suffix}']
        cluster._reconnect_monitoring_stack = Mock()
        cluster.monitoring_stack = stack
        cluster._preserve_monitoring_dir()
        suffix = stack.rename_containers.call_args.args[0]
        assert (tmp_path / '.kept-monitoring' / f'c1-{suffix[len("kept-"):]}').is_dir()

    @pytest.mark.parametrize('podman,euid,rootless,expected', [
        (True, 1000, False, ['--userns=keep-id', '--user', 'U']),
        (True, 0, False, ['--user', 'U']),
        (False, 1000, True, ['--user', '0:0']),
        (False, 1000, False, ['--user', 'U']),
    ])
    def test_user_args(self, podman, euid, rootless, expected):
        stack = MonitoringStack.__new__(MonitoringStack)
        stack._is_podman = lambda: podman
        stack._is_rootless_docker = lambda: rootless
        with patch('os.geteuid', return_value=euid):
            args = stack._user_args()
        assert args == [f'{os.getuid()}:{os.getgid()}' if a == 'U' else a for a in expected]

    def test_rootless_docker_detection(self):
        stack = MonitoringStack.__new__(MonitoringStack)
        stack._runtime = lambda: 'docker'
        with patch('subprocess.run') as run:
            run.return_value = Mock(stdout='[name=seccomp,profile=builtin name=rootless name=cgroupns]')
            assert stack._is_rootless_docker() is True
            run.return_value = Mock(stdout='[name=seccomp,profile=builtin]')
            assert stack._is_rootless_docker() is False

    def test_monitoring_dir_resolves_cluster_local_checkout(self, tmp_path, monkeypatch):
        monkeypatch.delenv('SCYLLA_MONITORING_DIR', raising=False)
        (tmp_path / 'scylla-monitoring').mkdir()
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        assert MonitoringStack(cluster).monitoring_dir == str(tmp_path / 'scylla-monitoring')

    @pytest.mark.parametrize('flag', ['--grafana-port=4000', '--prometheus-port=9200',
                                      '--alertmanager-port=9300', '--monitoring-dir=/'])
    def test_monitoring_options_require_monitoring(self, tmp_path, monkeypatch, flag):
        import optparse
        from ccmlib.cmds.cluster_cmds import ClusterCreateCmd
        monkeypatch.delenv('CCM_MONITORING', raising=False)
        cmd = ClusterCreateCmd()
        argv = ['--podman-image', 'img', '--config-dir', str(tmp_path), flag, 'c1']
        options, args = cmd.get_parser().parse_args(argv)
        with pytest.raises(SystemExit):
            cmd.validate(optparse.OptionParser(), options, args)
        options, args = cmd.get_parser().parse_args(['--monitoring'] + argv)
        cmd.validate(optparse.OptionParser(), options, args)

    def _cluster_for_start(self, start_nodes):
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *a, **k: None):
            cluster = ScyllaCluster(None, None)
        cluster._scylla_manager = None
        cluster.start_nodes = start_nodes
        cluster._ensure_monitoring_started = Mock()
        cluster._notify_topology_change = Mock()
        cluster.warning = Mock()
        cluster.monitoring_enabled = True
        cluster.monitoring_stack = None
        return cluster

    def test_failed_node_start_syncs_but_does_not_start_monitoring(self):
        cluster = self._cluster_for_start(Mock(side_effect=RuntimeError('node2 failed')))
        cluster._notify_topology_change.side_effect = OSError('podman gone')
        with pytest.raises(RuntimeError, match='node2'):  # not replaced by the monitoring error
            cluster.start()
        cluster._ensure_monitoring_started.assert_not_called()
        cluster._notify_topology_change.assert_called_once()
        cluster.warning.assert_called_once()
        assert cluster._notify_suspended is False

    @pytest.mark.parametrize('no_wait,starts', [(False, True), (True, False)])
    def test_start_monitoring_only_when_waiting(self, no_wait, starts):
        cluster = self._cluster_for_start(Mock(return_value=[]))
        cluster.start(no_wait=no_wait)
        assert cluster._ensure_monitoring_started.called is starts
        cluster._notify_topology_change.assert_called_once()  # a running stack learns of restarted nodes
        assert cluster.warning.called is no_wait  # --no-wait says monitoring wasn't started

    def test_start_rolls_back_containers_on_failure(self, tmp_path):
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = str(tmp_path)
        for name in ('_prepare_start', '_resolve_ports', 'update_targets', '_write_prometheus_config',
                     '_write_grafana_provisioning', '_start_prometheus', '_stop_containers'):
            setattr(stack, name, Mock())
        stack._start_grafana = Mock(side_effect=RuntimeError('grafana'))
        stack.is_running = Mock(return_value=False)
        with pytest.raises(RuntimeError, match='grafana'):
            stack.start()
        stack._start_prometheus.assert_called_once()
        assert stack._stop_containers.call_count == 2  # stale cleanup, then rollback

    def test_preserve_subdir_hint_includes_kept_dir(self, tmp_path, capsys):
        cluster = Cluster.__new__(Cluster)
        cluster.name = 'c1'
        cluster.get_path = lambda: str(tmp_path / 'c1')
        (tmp_path / 'c1' / 'monitoring').mkdir(parents=True)
        dest = cluster._preserve_subdir('monitoring', ['ccm-x-kept-1'], 'podman')
        assert os.path.isdir(dest) and not (tmp_path / 'c1' / 'monitoring').exists()
        assert f'podman rm -f --depend ccm-x-kept-1 && rm -rf {dest}' in capsys.readouterr().err
        (tmp_path / 'c1' / 'monitoring').mkdir()
        cluster.name = 'my c1'
        dest = cluster._preserve_subdir('monitoring', ['ccm-x-kept-1'], 'docker')
        assert f"&& rm -rf '{dest}'" in capsys.readouterr().err

    def test_enable_syncs_running_stack_without_running_nodes(self, capsys):
        from ccmlib.cmds.cluster_cmds import ClusterMonitoringCmd
        cmd = ClusterMonitoringCmd()
        cmd.options = Mock(monitoring_dir=None)
        stack = Mock(**{'is_running.return_value': True})
        cluster = Mock(nodes={}, monitoring_stack=stack)
        cmd._running_stack = lambda c: stack
        cmd._do_enable(cluster)
        stack.start.assert_not_called()
        stack.update_targets.assert_called_once()
        assert 'enabled and running' in capsys.readouterr().out


class TestReviewFixesRound2:
    @staticmethod
    def _stack(path='/tmp/test'):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = path
        return MonitoringStack(cluster)

    @pytest.mark.parametrize('ps', [Mock(returncode=1, stdout=''), Mock(returncode=0, stdout='LEFT')])
    def test_stop_raises_when_removal_unconfirmed(self, ps):
        stack = self._stack()
        if ps.stdout == 'LEFT':
            ps.stdout = stack._container_name('grafana')
        with patch('subprocess.run', return_value=ps), pytest.raises(RuntimeError):
            stack.stop()

    def test_rename_failure_aborts_preservation(self):
        stack = self._stack()
        with patch.object(stack, '_running_containers', return_value={stack._container_name('grafana')}), \
                patch('subprocess.run', side_effect=subprocess.CalledProcessError(1, 'rename')), \
                pytest.raises(RuntimeError):
            stack.rename_containers('kept-1')

    def test_detach_raises_while_still_attached(self):
        stack = self._stack()
        stack.cluster.network_topology.rack_networks = {('dc1', 'r1'): {'network_name': 'net1'}}
        still = Mock(returncode=0, stdout='{"podman": {}, "net1": {}}', stderr='')
        with patch('subprocess.run', return_value=still), patch.object(stack, '_is_podman', return_value=True), \
                pytest.raises(RuntimeError, match='net1'):
            stack.detach_cluster_networks()
        gone = Mock(returncode=0, stdout='{"podman": {}}', stderr='')
        with patch('subprocess.run', side_effect=[still, Mock(returncode=0), gone]), \
                patch.object(stack, '_is_podman', return_value=True):
            stack.detach_cluster_networks()

    def test_symlinked_cluster_path_finds_same_containers(self, tmp_path):
        (tmp_path / 'real').mkdir()
        (tmp_path / 'link').symlink_to(tmp_path / 'real')
        assert self._stack(str(tmp_path / 'link'))._container_name('prometheus') == \
            self._stack(str(tmp_path / 'real'))._container_name('prometheus')

    def test_relative_cluster_path_gives_absolute_mount_sources(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv('SCYLLA_MONITORING_DIR', raising=False)
        (tmp_path / 'c1' / 'scylla-monitoring').mkdir(parents=True)
        stack = self._stack('c1')
        assert stack._working_dir == str(tmp_path / 'c1' / 'monitoring')
        assert stack.monitoring_dir == str(tmp_path / 'c1' / 'scylla-monitoring')

    def test_kept_stack_keeps_in_cluster_checkout(self, tmp_path):
        cluster = Cluster.__new__(Cluster)
        cluster.name = 'c1'
        cluster.get_path = lambda: str(tmp_path / 'c1')
        (tmp_path / 'c1' / 'monitoring').mkdir(parents=True)
        (tmp_path / 'c1' / 'scylla-monitoring').mkdir()
        stack = Mock(monitoring_dir=str(tmp_path / 'c1' / 'scylla-monitoring'),
                     **{'_runtime.return_value': 'docker', 'rename_containers.return_value': ['ccm-x-kept']})
        cluster._reconnect_monitoring_stack = Mock()
        cluster.monitoring_stack = stack
        cluster._preserve_monitoring_dir()
        assert len(list((tmp_path / '.kept-scylla-monitoring').iterdir())) == 1
        assert not (tmp_path / 'c1' / 'scylla-monitoring').exists()

    def test_start_rechecks_health_of_running_stack(self):
        from ccmlib.cmds.cluster_cmds import ClusterMonitoringCmd
        cmd = ClusterMonitoringCmd()
        stack = Mock(**{'_wait_until_ready.side_effect': TimeoutError('grafana')})
        cmd._running_stack = lambda c: stack
        with pytest.raises(SystemExit):
            cmd._do_start(Mock())
        stack._wait_until_ready.assert_called_once()


class TestReviewFixesRound3:
    def test_runtime_detected_for_clusters_without_container_client(self):
        from ccmlib.container_client import ContainerRuntimeNotFoundError
        cluster = Mock(spec=['get_path', 'name'])
        cluster.get_path.return_value = '/tmp/x'
        stack = MonitoringStack(cluster)
        with patch('ccmlib.scylla_monitoring.get_container_client') as get_client:
            get_client.return_value.runtime_name = 'podman'  # podman-only host
            assert stack._runtime() == 'podman' and stack._runtime() == 'podman'
            get_client.assert_called_once()  # cached: `<runtime> version` is not free
            assert stack._is_podman()
        with patch('ccmlib.scylla_monitoring.get_container_client', side_effect=ContainerRuntimeNotFoundError()):
            assert MonitoringStack(cluster)._runtime() == 'docker'

    def test_rename_failure_rolls_back_earlier_renames(self):
        cluster = Mock()
        cluster.get_path.return_value = '/tmp/x'
        stack = MonitoringStack(cluster)
        prom, graf = stack._container_name('prometheus'), stack._container_name('grafana')
        calls = []

        def rename(name, new_name):
            calls.append((name, new_name))
            if name == graf:
                raise subprocess.CalledProcessError(1, 'rename')
        with patch.object(stack, '_running_containers', return_value={prom, graf}), \
                patch.object(stack, '_rename', side_effect=rename), pytest.raises(RuntimeError) as e:
            stack.rename_containers('kept-1')
        assert calls[-1] == (f'{prom}-kept-1', prom)
        assert 'remove manually' not in str(e.value)

        def rename_rollback_fails(name, new_name):
            if name in (graf, f'{prom}-kept-1'):
                raise subprocess.CalledProcessError(1, 'rename')
        with patch.object(stack, '_running_containers', return_value={prom, graf}), \
                patch.object(stack, '_rename', side_effect=rename_rollback_fails), \
                pytest.raises(RuntimeError, match=f'remove manually: {prom}-kept-1'):
            stack.rename_containers('kept-1')

    def test_start_persists_start_alertmanager(self, tmp_path):
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        cluster.monitoring_alertmanager = True
        stack = MonitoringStack(cluster, start_alertmanager=False)
        stack.monitoring_dir = str(tmp_path)
        for name in ('_stop_containers', '_prepare_start', '_resolve_ports', 'update_targets', '_write_prometheus_config',
                     '_write_grafana_provisioning', '_start_prometheus', '_start_grafana', '_wait_until_ready'):
            setattr(stack, name, Mock())
        stack._start()
        assert cluster.monitoring_alertmanager is False
        cluster._update_config.assert_called_once()

    def test_start_persists_bind_address(self, tmp_path, monkeypatch):
        monkeypatch.setenv('CCM_MONITORING_BIND_ADDRESS', '::1')
        cluster = Mock()
        cluster.get_path.return_value = str(tmp_path)
        cluster.monitoring_alertmanager, cluster.monitoring_bind_address = True, None
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = str(tmp_path)
        for name in ('_stop_containers', '_prepare_start', '_resolve_ports', 'update_targets',
                     '_write_prometheus_config', '_write_grafana_provisioning', '_start_prometheus',
                     '_start_grafana', '_start_alertmanager', '_wait_until_ready'):
            setattr(stack, name, Mock())
        stack._start()
        assert cluster.monitoring_bind_address == '::1'
        cluster._update_config.assert_called_once()

    def test_reconnect_passes_persisted_start_alertmanager(self, tmp_path):
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *a, **k: None):
            cluster = ScyllaCluster(None, None)
        cluster.monitoring_stack = None
        cluster.monitoring_dir = None
        cluster.grafana_port, cluster.prometheus_port, cluster.alertmanager_port = 3000, 9090, 9093
        cluster.monitoring_alertmanager = False
        cluster.monitoring_bind_address = '::1'
        cluster.get_path = lambda: str(tmp_path)
        (tmp_path / 'monitoring').mkdir()
        with patch('ccmlib.scylla_cluster.MonitoringStack') as stack_cls:
            cluster._reconnect_monitoring_stack()
        assert stack_cls.call_args.kwargs['start_alertmanager'] is False
        # A shell without CCM_MONITORING_BIND_ADDRESS must still reach the running stack.
        assert stack_cls.call_args.kwargs['bind_address'] == '::1'


class TestReviewFixesRound5:
    def _stack(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        cluster.nodelist.return_value = []
        cluster.is_podman.return_value = True
        cluster.network_topology.rack_networks = {('dc1', 'r1'): {'network_name': 'ccm-net-r1'}}
        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path / 'monitoring')
        return stack

    def test_stop_takes_start_lock(self, tmp_path):
        stack = self._stack(tmp_path)
        with patch('ccmlib.scylla_monitoring.fcntl.flock') as flock, \
                patch('subprocess.run', return_value=Mock(returncode=0, stdout='')):
            stack.stop()
        assert [os.path.basename(c[0][0].name) for c in flock.call_args_list] == ['.start.lock']

    def test_start_takes_ports_lock_after_cluster_lock(self, tmp_path, monkeypatch):
        monkeypatch.setenv('CCM_CONFIG_DIR', str(tmp_path))
        stack = self._stack(tmp_path)
        for name in ('is_running', '_stop_containers', '_prepare_start', '_start_containers', '_wait_until_ready'):
            setattr(stack, name, Mock(return_value=False))
        with patch('ccmlib.scylla_monitoring.fcntl.flock') as flock:
            stack.start()
        assert [os.path.basename(c[0][0].name) for c in flock.call_args_list] == \
            ['.start.lock', '.monitoring-ports.lock']
        stack._start_containers.assert_called_once()

    def test_ports_lock_held_until_ready_but_not_while_preparing(self, tmp_path, monkeypatch):
        monkeypatch.setenv('CCM_CONFIG_DIR', str(tmp_path))
        stack = self._stack(tmp_path)

        def ports_lock_held():
            with open(tmp_path / '.monitoring-ports.lock', 'w') as f:
                try:
                    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return False
                except BlockingIOError:
                    return True
        seen = {}
        stack.is_running = Mock(return_value=False)
        stack._stop_containers = Mock()
        stack._prepare_start = Mock(side_effect=lambda: seen.setdefault('prepare', ports_lock_held()))
        stack._start_containers = Mock()
        stack._wait_until_ready = Mock(side_effect=lambda timeout: seen.setdefault('wait', ports_lock_held()))
        stack.start()
        assert seen == {'prepare': False, 'wait': True}

    def test_ps_failure_means_unknown_not_absent(self, tmp_path):
        stack = self._stack(tmp_path)
        with patch('subprocess.run', return_value=Mock(returncode=125, stdout='')):
            assert stack._running_containers() is None
            assert stack.has_containers()  # so remove() won't delete mounted dirs
            assert not stack.is_running()
            with pytest.raises(RuntimeError, match='Could not list'):
                stack.rename_containers('kept-1')

    def test_remove_keeps_dir_when_monitoring_containers_may_remain(self, tmp_path):
        cluster = Cluster.__new__(Cluster)
        cluster.name = 'c1'
        cluster.nodes = {}
        cluster.get_path = lambda: str(tmp_path / 'c1')
        (tmp_path / 'c1').mkdir()
        cluster.stop = Mock()
        cluster.monitoring_stack = Mock(**{'has_containers.return_value': True})
        with pytest.raises(RuntimeError, match='Not removing'):
            cluster.remove()
        assert (tmp_path / 'c1').is_dir()

    @pytest.mark.parametrize('stack', [None, Mock(**{'rename_containers.return_value': []})])
    def test_keep_monitoring_without_containers_does_not_move_dir(self, tmp_path, stack):
        cluster = Cluster.__new__(Cluster)
        cluster.name = 'c1'
        cluster.get_path = lambda: str(tmp_path / 'c1')
        (tmp_path / 'c1' / 'monitoring').mkdir(parents=True)
        cluster._reconnect_monitoring_stack = Mock()
        cluster.monitoring_stack = stack
        cluster._preserve_monitoring_dir()
        assert not (tmp_path / '.kept-monitoring').exists()

    def test_detach_raises_when_inspect_fails(self, tmp_path):
        stack = self._stack(tmp_path)
        failed = Mock(returncode=125, stdout='', stderr='Cannot connect to the daemon')
        with patch('subprocess.run', return_value=failed) as mock_run, \
                pytest.raises(RuntimeError, match='Could not inspect'):
            stack.detach_cluster_networks()
        assert mock_run.call_count == 1  # no disconnect attempted

    def test_detach_is_noop_when_prometheus_missing(self, tmp_path):
        stack = self._stack(tmp_path)
        missing = Mock(returncode=125, stdout='', stderr='Error: no such object: "x"')
        with patch('subprocess.run', return_value=missing):
            stack.detach_cluster_networks()

    def test_update_targets_raises_after_writing_when_connect_fails(self, tmp_path):
        stack = self._stack(tmp_path)
        inspect = Mock(returncode=0, stdout='{"podman": {}}', stderr='')
        fail = Mock(returncode=1, stdout='', stderr='boom')
        with patch('subprocess.run', side_effect=lambda cmd, **kw: fail if 'connect' in cmd else inspect), \
                patch.object(stack, '_is_podman', return_value=True), \
                pytest.raises(RuntimeError, match='ccm-net-r1'):
            stack.update_targets()
        assert (tmp_path / 'monitoring' / 'prometheus' / 'targets' / 'scylla_servers.yml').exists()

    def test_writes_panel_sums_inserts_updates_deletes(self):
        from ccmlib.scylla_monitoring import _scylla_overview_dashboard
        panel = next(p for p in _scylla_overview_dashboard()['panels'] if p['title'] == 'Total Writes / sec')
        assert 'scylla_cql_(inserts|updates|deletes)' in panel['targets'][0]['expr']


class TestReviewFixesRound6:
    def _scylla_cluster(self, tmp_path):
        from ccmlib.scylla_cluster import ScyllaCluster
        with patch.object(ScyllaCluster, '__init__', lambda x, *a, **k: None):
            cluster = ScyllaCluster(None, None)
        cluster.monitoring_stack = None
        cluster.monitoring_enabled = True
        cluster.monitoring_dir = None
        cluster.grafana_port, cluster.prometheus_port, cluster.alertmanager_port = 3000, 9090, 9093
        cluster.monitoring_alertmanager = True
        cluster._scylla_manager = None
        cluster.skip_manager_server = False
        cluster.nodes, cluster.seeds = {}, []
        cluster.path, cluster.name = str(tmp_path), 'test'
        return cluster

    def test_remove_never_started_monitoring_needs_no_runtime(self, tmp_path):
        """--monitoring set but the stack never started: remove() works without Docker or Podman."""
        from ccmlib.container_client import ContainerRuntimeNotFoundError
        cluster = self._scylla_cluster(tmp_path)
        os.makedirs(cluster.get_path())
        with patch('ccmlib.scylla_monitoring.get_container_client', side_effect=ContainerRuntimeNotFoundError()), \
                patch('subprocess.run', side_effect=FileNotFoundError('docker')) as run, \
                patch.object(cluster, 'stop_nodes'):
            cluster.remove()
        run.assert_not_called()
        assert cluster.monitoring_stack is None
        assert not os.path.exists(cluster.get_path())

    def test_remove_still_fails_closed_once_monitoring_dir_exists(self, tmp_path):
        """A started (or half-started) stack with an unreachable runtime still blocks removal."""
        cluster = self._scylla_cluster(tmp_path)
        os.makedirs(os.path.join(cluster.get_path(), 'monitoring'))
        cluster.monitoring_runtime = 'docker'
        with patch('subprocess.run', side_effect=FileNotFoundError('docker')), \
                patch.object(cluster, 'stop_nodes'), pytest.raises(RuntimeError, match='monitoring containers'):
            cluster.remove()
        assert os.path.isdir(cluster.get_path())

    def test_persisted_runtime_wins_over_host_detection(self):
        cluster = Mock(spec=['get_path', 'name', 'monitoring_runtime'])
        cluster.get_path.return_value = '/tmp/x'
        cluster.monitoring_runtime = 'podman'
        with patch('ccmlib.scylla_monitoring.get_container_client') as get_client:
            get_client.return_value.runtime_name = 'docker'  # this shell selects Docker
            assert MonitoringStack(cluster)._runtime() == 'podman'
            get_client.assert_not_called()

    def test_persisted_runtime_wins_over_cluster_client(self):
        cluster = Mock()
        cluster.get_path.return_value = '/tmp/x'
        cluster.is_podman.return_value = False
        cluster.monitoring_runtime = 'podman'
        cluster.get_container_client.return_value.runtime_name = 'docker'
        assert MonitoringStack(cluster)._runtime() == 'podman'

    def test_stop_checks_inventory_of_persisted_runtime(self, tmp_path):
        """stop() must not see an empty Docker inventory as a clean stop of a Podman stack."""
        cluster = Mock(spec=['get_path', 'name', 'monitoring_runtime'])
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        cluster.monitoring_runtime = 'podman'
        stack = MonitoringStack(cluster)
        with patch('subprocess.run', return_value=Mock(returncode=0, stdout='', stderr='')) as run:
            stack.stop()
        assert {c[0][0][0] for c in run.call_args_list} == {'podman'}

    def test_start_persists_runtime(self, tmp_path):
        cluster = Mock(spec=['get_path', 'name', 'monitoring_runtime', 'monitoring_alertmanager',
                             'monitoring_bind_address', '_update_config'])
        cluster.get_path.return_value = str(tmp_path)
        cluster.monitoring_alertmanager, cluster.monitoring_bind_address = True, '127.0.0.1'
        cluster.monitoring_runtime = None
        stack = MonitoringStack(cluster)
        stack.monitoring_dir = str(tmp_path)
        for name in ('_stop_containers', '_prepare_start', '_resolve_ports', 'update_targets',
                     '_write_prometheus_config', '_write_grafana_provisioning', '_start_prometheus',
                     '_start_grafana', '_start_alertmanager', '_wait_until_ready'):
            setattr(stack, name, Mock())
        with patch('ccmlib.scylla_monitoring.get_container_client') as get_client:
            get_client.return_value.runtime_name = 'podman'
            stack._start()
        assert cluster.monitoring_runtime == 'podman'
        cluster._update_config.assert_called_once()

    @pytest.mark.parametrize('cls_name', ['ScyllaDockerCluster', 'ScyllaPodmanCluster'])
    def test_runtime_is_written_to_cluster_conf(self, tmp_path, cls_name):
        from ccmlib.scylla_docker_cluster import ScyllaDockerCluster
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster
        from ruamel.yaml import YAML
        cls = {'ScyllaDockerCluster': ScyllaDockerCluster, 'ScyllaPodmanCluster': ScyllaPodmanCluster}[cls_name]
        (tmp_path / 'test').mkdir()
        cluster = object.__new__(cls)
        cluster.__dict__.update(
            name='test', path=str(tmp_path), nodes={}, seeds=[], partitioner=None, _config_options={},
            _dse_config_options={}, use_vnodes=False, id=0, ipprefix=None, docker_image='img',
            podman_image='img', container_runtime=None, cluster_network=None, pinning=False,
            inter_rack_delay_ms=1, inter_dc_delay_ms=50, packet_loss_percent=0.0, network_topology=None,
            monitoring_enabled=True, monitoring_dir=None, grafana_port=3000, prometheus_port=9090,
            alertmanager_port=9093, monitoring_alertmanager=True, monitoring_runtime='podman', loader_set=None,
        )
        cluster._update_config()
        with open(tmp_path / 'test' / 'cluster.conf') as f:
            assert YAML().load(f)['monitoring_runtime'] == 'podman'

    def test_sync_fails_when_prometheus_inspection_fails(self, tmp_path):
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        cluster.nodelist.return_value = []
        cluster.is_podman.return_value = True
        cluster.network_topology.rack_networks = {('dc1', 'r1'): {'network_name': 'ccm-net-r1'}}
        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path)
        inspect_failed = Mock(returncode=125, stdout='', stderr='Error: cannot connect to podman')
        with patch('subprocess.run', return_value=inspect_failed) as run, \
                patch.object(stack, '_is_podman', return_value=True), \
                pytest.raises(RuntimeError, match='Could not inspect'):
            stack.update_targets()
        assert not [c for c in run.call_args_list if c[0][0][1:3] == ['network', 'connect']]

    def test_initial_start_skips_connect_when_prometheus_absent(self, tmp_path):
        """The initial update_targets() runs before Prometheus exists: confirmed absence is a no-op."""
        cluster = Mock()
        cluster.name = 'test'
        cluster.get_path.return_value = str(tmp_path)
        cluster.nodelist.return_value = []
        cluster.is_podman.return_value = True
        cluster.network_topology.rack_networks = {('dc1', 'r1'): {'network_name': 'ccm-net-r1'}}
        stack = MonitoringStack(cluster)
        stack._working_dir = str(tmp_path)
        absent = Mock(returncode=125, stdout='', stderr='Error: no such object: "ccm-test-prometheus"')
        with patch('subprocess.run', return_value=absent) as run, patch.object(stack, '_is_podman', return_value=True):
            stack.update_targets()
        assert not [c for c in run.call_args_list if c[0][0][1:3] == ['network', 'connect']]
