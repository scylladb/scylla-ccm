"""Integration tests for ScyllaPodmanCluster with multi-DC network topology.

These tests require:
- podman installed and working (rootless)
- SCYLLA_PODMAN_IMAGE env var set to a valid ScyllaDB container image
  (defaults to SCYLLA_DOCKER_IMAGE)

Run with: pytest tests/test_scylla_podman_cluster.py -v -m network_topology
"""

import logging
import re
import os
import time
import signal
import subprocess
import tempfile
import threading
import pytest
from collections import OrderedDict
from types import SimpleNamespace
from unittest.mock import patch
from ccmlib.node import TimeoutError

from ruamel.yaml import YAML

import ccmlib.scylla_podman_cluster as scylla_podman_cluster_module
from ccmlib.container_client import ContainerClientError, PodmanClient
from ccmlib.scylla_podman_cluster import (
    CONTAINER_NET_INTERFACE,
    PodmanNetworkTopology,
    PodmanProcess,
    ScyllaPodmanCluster,
    ScyllaPodmanNode,
    _copy_conf_dir,
    _get_container_host_pid,
    _nsenter_net_run,
)
from ccmlib.scylla_node import ScyllaNode
from ccmlib import common


@pytest.fixture(autouse=True)
def _stub_podman_client_singleton(request, monkeypatch):
    """Seed the module-level PodmanClient singleton with a bare stub so no
    test triggers a real `podman version` call, and test order can't affect
    which tests see that extra call when asserting exact command lists.

    Also stubs ``ccmlib.container_client.run`` -- the actual subprocess
    entry point every ``ContainerClient``/``PodmanClient`` method (including
    ones inherited from the base class that no individual test happens to
    mock) funnels through via ``_run_command``. Without this, a test that
    exercises an inherited method (e.g. ``inspect_container()`` via
    ``PodmanProcess.poll()``) shells out to a real ``podman`` binary, making
    this "unit" suite depend on podman being installed. Individual tests can
    still override this with their own ``monkeypatch.setattr(...)``.
    """
    # Integration tests drive real podman; stubbing makes every call "fail" silently.
    if request.node.get_closest_marker("network_topology"):
        yield
        return
    stub_client = object.__new__(PodmanClient)
    stub_client.runtime_name = "podman"
    stub_client.runtime_path = "podman"
    monkeypatch.setattr(scylla_podman_cluster_module, "_PODMAN_CLIENT", stub_client)

    def _default_fake_run(cmd, *args, **kwargs):
        return subprocess.CompletedProcess(cmd, returncode=1, stdout="", stderr="")

    monkeypatch.setattr("ccmlib.container_client.run", _default_fake_run)
    yield


# ============================================================================
# Unit tests for PodmanNetworkTopology (no podman required)
# ============================================================================


class TestPodmanNetworkTopology:
    """Unit tests for the topology/IP allocation logic."""

    @pytest.fixture
    def multi_dc_topology(self):
        """DC1: 2 racks (2+2 nodes), DC2: 1 rack (1 node)"""
        topology = OrderedDict(
            [
                ("DC1", OrderedDict([("RAC1", 2), ("RAC2", 2)])),
                ("DC2", OrderedDict([("RAC1", 1)])),
            ]
        )
        return PodmanNetworkTopology(
            cluster_name="test-cluster",
            topology=topology,
            inter_rack_delay_ms=1,
            inter_dc_delay_ms=50,
            packet_loss_percent=0.5,
        )

    def test_node_ip_assignment(self, multi_dc_topology):
        topo = multi_dc_topology
        # DC1/RAC1 => rack_idx=1
        assert topo.get_node_ip("node1") == "10.89.1.1"
        assert topo.get_node_ip("node2") == "10.89.1.2"
        # DC1/RAC2 => rack_idx=2
        assert topo.get_node_ip("node3") == "10.89.2.1"
        assert topo.get_node_ip("node4") == "10.89.2.2"
        # DC2/RAC1 => rack_idx=3
        assert topo.get_node_ip("node5") == "10.89.3.1"

    def test_network_naming(self, multi_dc_topology):
        topo = multi_dc_topology
        assert topo.get_node_network("node1") == "ccm-test-cluster-dc1-rac1"
        assert topo.get_node_network("node3") == "ccm-test-cluster-dc1-rac2"
        assert topo.get_node_network("node5") == "ccm-test-cluster-dc2-rac1"

    def test_network_naming_sanitization(self):
        """Names with special characters should be sanitized to alphanumeric + hyphens."""
        topology = OrderedDict([("DC_1.us east", OrderedDict([("RAC 1!", 1)]))])
        topo = PodmanNetworkTopology(
            cluster_name="my.cluster_v2",
            topology=topology,
        )
        net = topo.get_node_network("node1")
        assert net == "ccm-my-cluster-v2-dc-1-us-east-rac-1"

    def test_network_naming_uses_stable_fallback_for_empty_components(self):
        """All-invalid names should still yield non-empty, distinct podman-safe names."""
        topology = OrderedDict(
            [
                ("___", OrderedDict([("!!!", 1)])),
                ("---", OrderedDict([("@@@", 1)])),
            ]
        )
        topo = PodmanNetworkTopology(
            cluster_name="...",
            topology=topology,
        )

        names = [entry["network_name"] for entry in topo.rack_networks.values()]
        assert all("ccm-unnamed-" in name for name in names)
        assert names[0] != names[1]

    def test_custom_subnet_prefix(self):
        topology = OrderedDict([("DC1", OrderedDict([("RAC1", 2)]))])
        topo = PodmanNetworkTopology(
            cluster_name="test-cluster",
            topology=topology,
            subnet_prefix="10.123",
        )
        assert topo.get_node_ip("node1") == "10.123.1.1"
        assert [i["subnet"] for i in topo.rack_networks.values()] == ["10.123.1.0/24"]

    def test_rack_subnets(self, multi_dc_topology):
        topo = multi_dc_topology
        subnets = [i["subnet"] for i in topo.rack_networks.values()]
        assert subnets == [
            "10.89.1.0/24",
            "10.89.2.0/24",
            "10.89.3.0/24",
        ]

    def test_foreign_subnets_dc1_rac1(self, multi_dc_topology):
        topo = multi_dc_topology
        foreign = topo.get_foreign_subnets("node1")
        # node1 is in DC1/RAC1 (10.89.1.0/24)
        # Inter-rack same DC: DC1/RAC2 = 10.89.2.0/24
        assert foreign["inter_rack"] == ["10.89.2.0/24"]
        # Inter-DC: DC2/RAC1 = 10.89.3.0/24
        assert foreign["inter_dc"] == ["10.89.3.0/24"]

    def test_foreign_subnets_dc2(self, multi_dc_topology):
        topo = multi_dc_topology
        foreign = topo.get_foreign_subnets("node5")
        # node5 is in DC2/RAC1 (10.89.3.0/24)
        assert foreign["inter_rack"] == []
        assert set(foreign["inter_dc"]) == {"10.89.1.0/24", "10.89.2.0/24"}

    def test_routes_for_node(self, multi_dc_topology):
        topo = multi_dc_topology
        routes = topo.get_routes_for_node("node1")
        # node1 is in DC1/RAC1, gateway = 10.89.1.254
        # Should have routes to 10.89.2.0/24 and 10.89.3.0/24
        assert len(routes) == 2
        destinations = {r[0] for r in routes}
        assert destinations == {"10.89.2.0/24", "10.89.3.0/24"}
        # All go through the same gateway
        assert all(r[1] == "10.89.1.254" for r in routes)

    def test_tc_commands_structure(self, multi_dc_topology):
        topo = multi_dc_topology
        cmds = topo.build_tc_commands("node1")
        # Should have: root qdisc, inter-rack netem, inter-rack filter,
        #              inter-dc netem, inter-dc filter
        assert any("prio bands 4" in c for c in cmds), "Missing root prio qdisc"
        assert any("netem delay 1ms" in c for c in cmds), "Missing inter-rack delay"
        assert any("netem delay 50ms" in c for c in cmds), "Missing inter-DC delay"
        assert any("loss 0.5%" in c for c in cmds), "Missing packet loss"
        # Filter for inter-rack subnet
        assert any("10.89.2.0/24" in c and "flowid 1:2" in c for c in cmds)
        # Filter for inter-DC subnet
        assert any("10.89.3.0/24" in c and "flowid 1:3" in c for c in cmds)

    def test_tc_commands_no_delay(self):
        """When delays are 0, no netem qdiscs should be created."""
        topology = OrderedDict(
            [
                ("DC1", OrderedDict([("RAC1", 1), ("RAC2", 1)])),
            ]
        )
        topo = PodmanNetworkTopology(
            cluster_name="test",
            topology=topology,
            inter_rack_delay_ms=0,
            inter_dc_delay_ms=0,
        )
        cmds = topo.build_tc_commands("node1")
        # No delay/loss configured: no tc commands at all
        assert cmds == []

    def test_tc_commands_packet_loss_without_delay(self):
        """Packet loss should be applied even when inter-DC delay is 0."""
        topology = OrderedDict(
            [
                ("DC1", OrderedDict([("RAC1", 1)])),
                ("DC2", OrderedDict([("RAC1", 1)])),
            ]
        )
        topo = PodmanNetworkTopology(
            cluster_name="test",
            topology=topology,
            inter_rack_delay_ms=0,
            inter_dc_delay_ms=0,
            packet_loss_percent=5.0,
        )
        cmds = topo.build_tc_commands("node1")
        # Should have: root qdisc + netem with loss (no delay) + filter
        assert any("loss 5.0%" in c for c in cmds), f"Missing packet loss in tc commands: {cmds}"
        assert not any("delay" in c for c in cmds), f"Unexpected delay in tc commands: {cmds}"

    def test_serialization_roundtrip(self, multi_dc_topology):
        topo = multi_dc_topology
        data = topo.to_dict()
        restored = PodmanNetworkTopology.from_dict("test-cluster", data)
        assert restored.get_node_ip("node1") == topo.get_node_ip("node1")
        assert restored.get_node_ip("node5") == topo.get_node_ip("node5")
        assert restored.inter_rack_delay_ms == topo.inter_rack_delay_ms
        assert restored.inter_dc_delay_ms == topo.inter_dc_delay_ms
        assert restored.packet_loss_percent == topo.packet_loss_percent
        assert [i["subnet"] for i in restored.rack_networks.values()] == [i["subnet"] for i in topo.rack_networks.values()]
        assert restored.subnet_prefix == topo.subnet_prefix

    def test_single_dc_topology(self):
        """Single DC with 1 rack collapses correctly."""
        topology = OrderedDict(
            [
                ("dc1", OrderedDict([("RAC1", 3)])),
            ]
        )
        topo = PodmanNetworkTopology(
            cluster_name="single",
            topology=topology,
        )
        assert topo.get_node_ip("node1") == "10.89.1.1"
        assert topo.get_node_ip("node3") == "10.89.1.3"
        assert len([i["subnet"] for i in topo.rack_networks.values()]) == 1
        # No foreign subnets
        foreign = topo.get_foreign_subnets("node1")
        assert foreign["inter_rack"] == []
        assert foreign["inter_dc"] == []

    def test_parse_topology_int(self):
        """Integer nodes argument."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        result = ScyllaPodmanCluster._parse_topology(None, 3)
        assert result == OrderedDict([("dc1", OrderedDict([("RAC1", 3)]))])

    def test_parse_topology_list(self):
        """List nodes argument (multi-DC, 1 rack each)."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        result = ScyllaPodmanCluster._parse_topology(None, [2, 3])
        assert result == OrderedDict(
            [
                ("dc1", OrderedDict([("RAC1", 2)])),
                ("dc2", OrderedDict([("RAC1", 3)])),
            ]
        )

    def test_parse_topology_rejects_negative_count(self):
        """A negative rack count must not silently shrink the cluster."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        with pytest.raises(common.ArgumentError):
            ScyllaPodmanCluster._parse_topology(None, {"dc1": {"R1": -1, "R2": 2}})

    def test_parse_topology_dict_with_list(self):
        """Dict with list values (multi-rack)."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        result = ScyllaPodmanCluster._parse_topology(None, {"DC1": [2, 2], "DC2": [1]})
        assert result == OrderedDict(
            [
                ("DC1", OrderedDict([("RAC1", 2), ("RAC2", 2)])),
                ("DC2", OrderedDict([("RAC1", 1)])),
            ]
        )

    def test_validation_too_many_nodes_gateway_collision(self):
        """Rack with >= 254 nodes should fail (gateway IP collision)."""
        topology = OrderedDict(
            [
                ("dc1", OrderedDict([("RAC1", 1)])),
                ("dc2", OrderedDict([("RAC1", 254)])),
            ]
        )
        with pytest.raises(ValueError, match="gateway"):
            PodmanNetworkTopology(cluster_name="test", topology=topology)

    def test_validation_reserves_monitoring_ip(self):
        """253 nodes would take gateway-1, which monitoring's Prometheus uses."""
        topology = OrderedDict([("dc1", OrderedDict([("RAC1", 253)]))])
        with pytest.raises(ValueError, match="monitoring"):
            PodmanNetworkTopology(cluster_name="test", topology=topology)
        PodmanNetworkTopology(cluster_name="test", topology=OrderedDict([("dc1", OrderedDict([("RAC1", 252)]))]))
        # A rack saved before the reservation must still load (to stop/remove it).
        loaded = PodmanNetworkTopology.from_dict("test", {"topology": {"dc1": {"RAC1": 253}}})
        assert len(loaded.node_assignments) == 253
        with pytest.raises(ValueError, match=r"max 253 nodes per rack \(gateway is at .254\)$"):
            PodmanNetworkTopology.from_dict("test", {"topology": {"dc1": {"RAC1": 254}}})

    def test_validation_too_many_racks(self):
        """More than 255 racks should fail (subnet exhaustion)."""
        racks = OrderedDict([(f"RAC{i}", 1) for i in range(1, 257)])
        topology = OrderedDict([("dc1", racks)])
        with pytest.raises(ValueError, match="Too many racks"):
            PodmanNetworkTopology(cluster_name="test", topology=topology)

    def test_2dc_3az_topology(self):
        """2 DCs x 3 AZs, 1 node per AZ, 40ms inter-DC, 1ms inter-AZ — matches docs example."""
        topology = OrderedDict(
            [
                (
                    "DC1",
                    OrderedDict([("AZ1", 1), ("AZ2", 1), ("AZ3", 1)]),
                ),
                (
                    "DC2",
                    OrderedDict([("AZ1", 1), ("AZ2", 1), ("AZ3", 1)]),
                ),
            ]
        )
        topo = PodmanNetworkTopology(
            cluster_name="mycluster",
            topology=topology,
            inter_rack_delay_ms=1,
            inter_dc_delay_ms=40,
            packet_loss_percent=0.0,
        )

        # 6 nodes, 6 rack subnets
        assert len(topo.node_assignments) == 6
        assert len([i["subnet"] for i in topo.rack_networks.values()]) == 6

        # IP assignments match docs
        assert topo.get_node_ip("node1") == "10.89.1.1"  # DC1/AZ1
        assert topo.get_node_ip("node2") == "10.89.2.1"  # DC1/AZ2
        assert topo.get_node_ip("node3") == "10.89.3.1"  # DC1/AZ3
        assert topo.get_node_ip("node4") == "10.89.4.1"  # DC2/AZ1
        assert topo.get_node_ip("node5") == "10.89.5.1"  # DC2/AZ2
        assert topo.get_node_ip("node6") == "10.89.6.1"  # DC2/AZ3

        # Network names match docs
        assert topo.get_node_network("node1") == "ccm-mycluster-dc1-az1"
        assert topo.get_node_network("node4") == "ccm-mycluster-dc2-az1"

        # Client on first rack

        # Foreign subnets for node1 (DC1/AZ1)
        foreign = topo.get_foreign_subnets("node1")
        assert set(foreign["inter_rack"]) == {"10.89.2.0/24", "10.89.3.0/24"}
        assert set(foreign["inter_dc"]) == {
            "10.89.4.0/24",
            "10.89.5.0/24",
            "10.89.6.0/24",
        }

        # tc commands for node1 — verify structure matches docs
        cmds = topo.build_tc_commands("node1")
        assert any("prio bands 4" in c for c in cmds)
        assert any("netem delay 1ms" in c for c in cmds)
        assert any("netem delay 40ms" in c for c in cmds)
        # Inter-AZ filters (band 2)
        assert any("10.89.2.0/24" in c and "flowid 1:2" in c for c in cmds)
        assert any("10.89.3.0/24" in c and "flowid 1:2" in c for c in cmds)
        # Inter-DC filters (band 3)
        assert any("10.89.4.0/24" in c and "flowid 1:3" in c for c in cmds)
        assert any("10.89.5.0/24" in c and "flowid 1:3" in c for c in cmds)
        assert any("10.89.6.0/24" in c and "flowid 1:3" in c for c in cmds)
        # No packet loss since 0.0%
        assert not any("loss" in c for c in cmds)

    def test_validation_negative_inter_rack_delay(self):
        """Negative inter-rack delay should fail."""
        topology = OrderedDict([("dc1", OrderedDict([("RAC1", 1)]))])
        with pytest.raises(ValueError, match="inter_rack_delay_ms must be >= 0"):
            PodmanNetworkTopology(
                cluster_name="test", topology=topology, inter_rack_delay_ms=-1
            )

    def test_validation_negative_inter_dc_delay(self):
        """Negative inter-DC delay should fail."""
        topology = OrderedDict([("dc1", OrderedDict([("RAC1", 1)]))])
        with pytest.raises(ValueError, match="inter_dc_delay_ms must be >= 0"):
            PodmanNetworkTopology(
                cluster_name="test", topology=topology, inter_dc_delay_ms=-5
            )

    def test_validation_packet_loss_out_of_range(self):
        """Packet loss outside 0-100 should fail."""
        topology = OrderedDict([("dc1", OrderedDict([("RAC1", 1)]))])
        with pytest.raises(ValueError, match="packet_loss_percent must be between"):
            PodmanNetworkTopology(
                cluster_name="test", topology=topology, packet_loss_percent=101.0
            )
        with pytest.raises(ValueError, match="packet_loss_percent must be between"):
            PodmanNetworkTopology(
                cluster_name="test", topology=topology, packet_loss_percent=-0.1
            )


class TestPodmanProcess:
    """Unit tests for PodmanProcess."""

    def test_poll_returns_none_initially(self):
        """A new PodmanProcess should have returncode=None."""
        p = PodmanProcess("nonexistent-container-id-12345")
        assert p.returncode is None

    def test_poll_detects_missing_container(self):
        """poll() should set returncode=-1 for a non-existent container."""
        p = PodmanProcess("nonexistent-container-id-12345")
        result = p.poll()
        # Container doesn't exist, so returncode should be set to -1
        assert result == -1
        assert p.returncode == -1

    def test_poll_caches_returncode(self):
        """Once returncode is set, poll() should return it without re-checking."""
        p = PodmanProcess("nonexistent-container-id-12345")
        p.returncode = 42
        assert p.poll() == 42

    def test_poll_treats_paused_container_as_alive(self, monkeypatch):
        """A paused container should not be treated as an exited process."""
        p = PodmanProcess("paused-container-id")

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._get_container_host_pid",
            lambda cid: 99999,
        )
        monkeypatch.setattr(
            os.path,
            "isdir",
            lambda path: path == "/proc/99999",
        )

        assert p.poll() is None
        assert p.returncode is None

    def test_poll_detects_scylla_service_crash(self, monkeypatch):
        """Container up but scylla FATAL in supervisord counts as exited."""
        state = {"v": "RUNNING"}
        p = PodmanProcess("c", service_status=lambda: state["v"])
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._get_container_host_pid", lambda cid: 99999
        )
        monkeypatch.setattr(os.path, "isdir", lambda path: path == "/proc/99999")

        assert p.poll() is None
        state["v"] = "FATAL"
        p._last_poll_ts = p._last_service_ts = 0.0
        assert p.poll() == -1


class TestFilterArgs:
    """Unit tests for ScyllaPodmanNode.filter_args."""

    def test_filter_args_does_not_mutate_input(self):
        """filter_args should not modify the original list."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        original = [
            "scylla",
            "--opt1",
            "val1",
            "--overprovisioned",
            "--seeds",
            "10.0.0.1",
        ]
        original_copy = list(original)
        ScyllaPodmanNode.filter_args(original)
        assert original == original_copy, "filter_args mutated the input list"

    def test_filter_args_skips_preamble_and_options_file(self):
        """filter_args should skip the launch binary, --options-file, and
        --log-to-stdout while keeping whitelisted flags."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        args = [
            "/path/to/scylla",
            "--options-file",
            "/path/to/scylla.yaml",
            "--log-to-stdout",
            "1",
            "--smp",
            "2",
            "--memory",
            "512M",
            "--seeds",
            "10.0.0.1",
            "--developer-mode",
            "true",
            "--default-log-level",
            "debug",
        ]
        result = ScyllaPodmanNode.filter_args(args)
        assert "--default-log-level" in result
        assert "--options-file" not in result
        assert "--log-to-stdout" not in result
        assert "/path/to/scylla" not in result
        assert "--seeds" in result
        assert "10.0.0.1" in result
        assert "--smp" in result
        assert "2" in result
        # --developer-mode true should become --developer-mode 1
        idx = result.index("--developer-mode")
        assert result[idx + 1] == "1"

    def test_filter_args_preserves_boolean_flags(self):
        """Boolean flags should not consume the following flag as their value."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        args = [
            "/path/to/scylla",
            "--options-file",
            "/path/to/scylla.yaml",
            "--experimental",
            "--smp",
            "2",
            "--disable-version-check",
            "--memory",
            "512M",
        ]

        result = ScyllaPodmanNode.filter_args(args)

        assert result == [
            "--experimental",
            "--smp",
            "2",
            "--disable-version-check",
            "--memory",
            "512M",
            "--io-setup",
            "0",
        ]

    def test_filter_args_preserves_unknown_flags_for_forward_compatibility(self):
        """Unknown Scylla flags should pass through rather than being dropped."""

        args = [
            "/path/to/scylla",
            "--options-file",
            "/path/to/scylla.yaml",
            "--kernel-page-cache",
            "1",
            "--max-networking-io-control-blocks",
            "1000",
            "--log-to-stdout",
            "1",
        ]

        result = ScyllaPodmanNode.filter_args(args)

        assert result == [
            "--kernel-page-cache",
            "1",
            "--max-networking-io-control-blocks",
            "1000",
            "--io-setup",
            "0",
        ]

    def test_filter_args_always_injects_io_setup_0(self):
        """--io-setup 0 is always present in output so iotune never runs."""

        # Not present in input → injected
        result = ScyllaPodmanNode.filter_args(["--smp", "2"])
        assert "--io-setup" in result
        assert result[result.index("--io-setup") + 1] == "0"

        # Already present as 1 → overridden to 0
        result = ScyllaPodmanNode.filter_args(["--smp", "2", "--io-setup", "1"])
        assert result.count("--io-setup") == 1
        assert result[result.index("--io-setup") + 1] == "0"

        # Present as --io-setup=1 → replaced
        result = ScyllaPodmanNode.filter_args(["--smp", "2", "--io-setup=1"])
        assert "--io-setup=1" not in result
        assert "--io-setup" in result
        assert result[result.index("--io-setup") + 1] == "0"


class TestPodmanNodeBehavior:
    def test_get_rack_ip_rejects_node_outside_topology(self):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node9"
        node.cluster = SimpleNamespace(
            network_topology=SimpleNamespace(node_assignments={"node1": {}})
        )
        with pytest.raises(NotImplementedError, match="fixed topology"):
            node._get_rack_ip()

    def test_cluster_add_rejects_node_outside_topology(self):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.network_topology = SimpleNamespace(node_assignments={"node1": {}})
        cluster.nodes = {}
        with pytest.raises(NotImplementedError, match="fixed topology"):
            cluster.add(SimpleNamespace(name="node9"), is_seed=False)
        assert cluster.nodes == {}

    def test_wait_for_binary_interface_checks_inside_container(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.cluster = SimpleNamespace(version=lambda: "2026.1", nodes={})
        node.network_interfaces = {"binary": ("10.90.1.1", 9042)}
        node.pid = "container-id"

        seen = {"wait_for": False, "run": []}

        def fake_run(cmd, stdout=None, stderr=None, **kwargs):
            seen["run"].append(cmd)
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        def fake_wait_for(func, timeout, first=0.0, step=1.0):
            seen["wait_for"] = True
            return func()

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.common.wait_for", fake_wait_for
        )

        node.wait_for_binary_interface(timeout=5)

        assert seen["wait_for"]
        assert seen["run"] == [
            [
                "podman",
                "exec",
                "container-id",
                "bash",
                "-c",
                "echo > /dev/tcp/10.90.1.1/9042",
            ]
        ]

    def test_wait_for_binary_interface_uses_remaining_timeout_after_log_wait(
        self, monkeypatch
    ):
        """Verify that remaining_timeout is correctly computed from kwargs."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.cluster = SimpleNamespace(version=lambda: "2026.1", nodes={})
        node.network_interfaces = {"binary": ("10.90.1.1", 9042)}
        node.pid = "container-id"
        node.name = "node1"

        # A fixed-length iterator here would be fragile: any incidental extra
        # time.time() call elsewhere in the exercised code path (for example
        # inside logging, which itself calls time.time() to timestamp
        # records) would raise StopIteration despite being irrelevant to
        # what this test verifies. Keep returning the last value once the
        # scripted sequence is exhausted instead.
        timeline = [100.0, 101.25, 101.25]

        def fake_time():
            if len(timeline) > 1:
                return timeline.pop(0)
            return timeline[0]

        observed = {}

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.time.time",
            fake_time,
        )
        monkeypatch.setattr(
            "ccmlib.container_client.run",
            lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout="", stderr=""),
        )

        def fake_wait_for(func, timeout, first=0.0, step=1.0):
            observed["timeout"] = timeout
            return func()

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.common.wait_for", fake_wait_for
        )

        node.wait_for_binary_interface(timeout=5)

        assert observed["timeout"] == pytest.approx(3.75)

    def test_wait_for_binary_interface_times_out_when_container_probe_fails(
        self, monkeypatch
    ):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.cluster = SimpleNamespace(version=lambda: "2026.1", nodes={})
        node.network_interfaces = {"binary": ("10.90.1.1", 9042)}
        node.pid = "container-id"

        monkeypatch.setattr(
            "ccmlib.container_client.run",
            lambda *args, **kwargs: SimpleNamespace(returncode=1, stdout="", stderr=""),
        )
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.common.wait_for",
            lambda func, timeout, first=0.0, step=1.0: False,
        )

        with pytest.raises(TimeoutError, match="10.90.1.1:9042"):
            node.wait_for_binary_interface(timeout=5)

    def test_get_tool_raises_when_pid_is_none(self):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = None

        with pytest.raises(RuntimeError, match="no running container"):
            node.get_tool("cqlsh")

    def test_setup_routes_raises_on_failure(self, monkeypatch):
        """Node-level _setup_routes() should raise RuntimeError on route failures."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = "container-id"
        node.cluster = SimpleNamespace(
            network_topology=SimpleNamespace(
                get_routes_for_node=lambda node_name: [
                    ("10.89.2.0/24", "10.89.1.254"),
                    ("10.89.3.0/24", "10.89.1.254"),
                ]
            )
        )

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._get_container_host_pid",
            lambda container_id: 12345,
        )
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.run",
            lambda *args, **kwargs: SimpleNamespace(
                returncode=2, stderr="RTNETLINK: File exists"
            ),
        )

        with pytest.raises(RuntimeError, match=r"2 route\(s\).*node1"):
            node._setup_routes()

    def test_start_scylla_refreshes_cpu_assignments_before_pinning(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = None
        node.log_thread = None
        node.mark = 0
        node._fresh_container = False
        node._cached_supervisor_programs = {"scylla"}

        cluster = SimpleNamespace(pinning=True, _cpu_assignments={})

        def refresh_cpu_assignments():
            cluster._cpu_assignments = {"node1": [4, 5]}

        cluster._refresh_cpu_assignments = refresh_cpu_assignments
        node.cluster = cluster

        observed = {}

        monkeypatch.setattr(node, "filter_args", lambda args: args)

        def fake_pinning(args):
            observed["assignments"] = dict(cluster._cpu_assignments)
            return args

        monkeypatch.setattr(node, "_pinning_scylla_args", fake_pinning)
        monkeypatch.setattr(
            node,
            "create_container",
            lambda args: setattr(node, "pid", "container123"),
        )
        monkeypatch.setattr(node, "service_status", lambda service_name: "RUNNING")
        monkeypatch.setattr(node, "_scylla_service_name", lambda: "scylla")
        monkeypatch.setattr(node, "get_path", lambda: "/tmp/node1")
        # Container id must be persisted even if Scylla never comes UP.
        monkeypatch.setattr(node, "_update_config", lambda: observed.setdefault("saved_pid", node.pid))

        process = node._start_scylla([], [], False, False, False, False, {})

        assert observed["assignments"] == {"node1": [4, 5]}
        assert observed["saved_pid"] == "container123"
        assert process.pid == "container123"
        # Without the status callback a scylla crash in a live container goes unseen.
        assert process._service_status() == "RUNNING"


class TestPodmanClusterBehavior:
    def test_populate_retries_with_another_subnet_prefix_on_collision(
        self, monkeypatch
    ):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.path = "/tmp/ccm"
        cluster.name = "testcluster"
        cluster.inter_rack_delay_ms = 1
        cluster.inter_dc_delay_ms = 50
        cluster.packet_loss_percent = 0.0
        cluster.network_topology = None
        cluster.nodes = OrderedDict()
        cluster.snitch = "org.apache.cassandra.locator.GossipingPropertyFileSnitch"
        cluster.seeds = []
        cluster.use_vnodes = False
        cluster._config_options = {}
        cluster._scylla_manager = None
        cluster.pinning = False
        cluster._cpu_assignments = {}
        cluster._log_manager = SimpleNamespace()

        monkeypatch.setattr(
            cluster,
            "_parse_topology",
            lambda nodes: OrderedDict([("DC1", OrderedDict([("RAC1", 1)]))]),
        )
        monkeypatch.setattr(cluster, "set_configuration_options", lambda values: None)
        monkeypatch.setattr(
            cluster, "balanced_tokens", lambda node_count: [None] * node_count
        )
        monkeypatch.setattr(
            cluster,
            "balanced_tokens_across_dcs",
            lambda node_locations: [None] * len(node_locations),
        )
        monkeypatch.setattr(cluster, "new_node", lambda *args, **kwargs: None)
        monkeypatch.setattr(cluster, "_update_config", lambda *args, **kwargs: None)
        monkeypatch.setattr(cluster, "cluster_cleanup", lambda: None)
        monkeypatch.setattr(cluster, "_prepare_cluster_permissions", lambda: None)
        monkeypatch.setattr(cluster, "_ensure_image_pulled", lambda: None)

        attempted_prefixes = []
        prefixes = iter(["10.89", "10.90"])

        def fake_find_available_subnet_prefix(exclude_prefixes=None):
            prefix = next(prefixes)
            attempted_prefixes.append(prefix)
            return prefix

        def fake_create_networks(self):
            if self.subnet_prefix == "10.89":
                raise RuntimeError(
                    "Failed to create podman network test: Error: subnet 10.89.1.0/24 is already used on the host or by another config"
                )

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._find_available_subnet_prefix",
            fake_find_available_subnet_prefix,
        )
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.PodmanNetworkTopology.create_networks",
            fake_create_networks,
        )

        cluster.populate(1)

        assert attempted_prefixes == ["10.89", "10.90"]
        assert cluster.network_topology is not None
        assert cluster.network_topology.subnet_prefix == "10.90"
        assert cluster.network_topology.get_node_ip("node1") == "10.90.1.1"

    def test_populate_honors_env_subnet_prefix_without_retry(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.path = "/tmp/ccm"
        cluster.name = "testcluster"
        cluster.inter_rack_delay_ms = 1
        cluster.inter_dc_delay_ms = 50
        cluster.packet_loss_percent = 0.0
        cluster.network_topology = None
        cluster.nodes = OrderedDict()
        cluster.snitch = "org.apache.cassandra.locator.GossipingPropertyFileSnitch"
        cluster.seeds = []
        cluster.use_vnodes = False
        cluster._config_options = {}
        cluster._scylla_manager = None
        cluster.pinning = False
        cluster._cpu_assignments = {}

        monkeypatch.setattr(
            cluster,
            "_parse_topology",
            lambda nodes: OrderedDict([("DC1", OrderedDict([("RAC1", 1)]))]),
        )
        monkeypatch.setattr(cluster, "set_configuration_options", lambda values: None)
        monkeypatch.setattr(
            cluster, "balanced_tokens", lambda node_count: [None] * node_count
        )
        monkeypatch.setattr(
            cluster,
            "balanced_tokens_across_dcs",
            lambda node_locations: [None] * len(node_locations),
        )
        monkeypatch.setattr(cluster, "new_node", lambda *args, **kwargs: None)
        monkeypatch.setattr(cluster, "_update_config", lambda *args, **kwargs: None)
        monkeypatch.setattr(cluster, "cluster_cleanup", lambda: None)
        monkeypatch.setattr(cluster, "_ensure_image_pulled", lambda: None)
        monkeypatch.setenv("CCM_PODMAN_SUBNET_PREFIX", "10.123")

        def fake_create_networks(self):
            raise RuntimeError(
                "Failed to create podman network test: Error: subnet 10.123.1.0/24 is already used on the host or by another config"
            )

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.PodmanNetworkTopology.create_networks",
            fake_create_networks,
        )

        with pytest.raises(RuntimeError, match="already used"):
            cluster.populate(1)

    def test_cluster_add_rejected_for_podman(self):
        from ccmlib.cmds.cluster_cmds import ClusterAddCmd

        cmd = object.__new__(ClusterAddCmd)
        cmd.options = SimpleNamespace(
            scylla_node=True,
            bootstrap=False,
            is_seed=False,
            data_center=None,
            rack=None,
        )
        cmd.cluster = SimpleNamespace(is_podman=lambda: True, is_docker=lambda: False)
        cmd.name = "node4"
        cmd.storage = ("10.0.0.4", 7000)
        cmd.binary = ("10.0.0.4", 9042)
        cmd.jmx_port = "7199"
        cmd.remote_debug_port = "0"
        cmd.initial_token = None

        with patch("sys.exit", side_effect=SystemExit(1)):
            with pytest.raises(SystemExit):
                cmd.run()

    def test_clear_preserves_topology_for_restart(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.network_topology = SimpleNamespace(destroy_networks=lambda: None)
        cluster.nodes = OrderedDict(
            node1=SimpleNamespace(name="node1", _detach_container=lambda: [], clear=lambda: None)
        )

        topology = cluster.network_topology
        cluster.clear()

        assert cluster.network_topology is topology

    def test_clear_keeps_data_of_nodes_whose_container_survived(self):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cleared = []
        cluster.nodes = OrderedDict(
            (name, SimpleNamespace(name=name, clear=lambda n=name: cleared.append(n)))
            for name in ("node1", "node2")
        )
        cluster._batch_remove_nodes = lambda nodes: {"node1"}

        with pytest.raises(RuntimeError, match="node1"):
            cluster.clear()

        assert cleared == ["node2"]

    def test_clear_stops_monitoring_first(self):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        order = []
        cluster.nodes = OrderedDict(node1=SimpleNamespace(name="node1", clear=lambda: order.append("clear")))
        cluster._stop_monitoring = lambda: order.append("monitoring")
        cluster._batch_remove_nodes = lambda nodes: order.append("rm") or set()
        cluster.clear()
        assert order == ["monitoring", "rm", "clear"]

        cluster._stop_monitoring = lambda: (_ for _ in ()).throw(RuntimeError("podman gone"))
        cluster.clear()  # monitoring errors are only logged

    def test_failed_populate_rollback_keeps_reused_networks(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import PodmanNetworkTopology

        removed = []
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._get_podman_client",
            lambda: SimpleNamespace(remove_network=lambda name, force, check: removed.append(name)),
        )
        topo = object.__new__(PodmanNetworkTopology)
        topo.created_networks = ["new-net"]

        topo.destroy_created_networks()

        assert removed == ["new-net"]
        assert topo.created_networks == []

    def test_remove_keeps_cluster_dir_when_container_survives(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        destroyed = []
        cluster.network_topology = SimpleNamespace(destroy_networks=lambda: destroyed.append("networks"))
        cluster.nodes = OrderedDict(node1=SimpleNamespace(name="node1"))
        cluster._log_manager = None
        cluster._batch_remove_nodes = lambda nodes: {"node1"}
        # stop() never runs on this path: monitoring must still go before its networks do
        cluster.monitoring_stack = SimpleNamespace(stop=lambda: destroyed.append("monitoring"))
        cluster._reconnect_monitoring_stack = lambda: None
        monkeypatch.setattr(
            "ccmlib.cluster.Cluster.remove", lambda self, **kw: pytest.fail("must not delete dirs")
        )

        with pytest.raises(RuntimeError, match="node1"):
            cluster.remove()
        assert destroyed == ["monitoring", "networks"]

    def test_remove_node_keeps_dir_when_container_survives(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        node = SimpleNamespace(name="node1", remove=lambda: False, get_path=lambda: "/x/node1")
        base_kw = {}
        monkeypatch.setattr("ccmlib.cluster.Cluster.remove", lambda self, **kw: base_kw.update(kw))
        cluster.remove_dir_with_retry = lambda path: pytest.fail("must not delete dir")

        with pytest.raises(RuntimeError, match="node1"):
            cluster.remove(node=node)
        assert base_kw["remove_node_dir"] is False

    def test_remove_node_deletes_dir_after_container(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        order = []
        node = SimpleNamespace(
            name="node1", remove=lambda: order.append("rm") or True, get_path=lambda: "/x/node1"
        )
        monkeypatch.setattr("ccmlib.cluster.Cluster.remove", lambda self, **kw: None)
        cluster.remove_dir_with_retry = lambda path: order.append(path)

        cluster.remove(node=node)
        assert order == ["rm", "/x/node1"]

    def test_zeroed_shaping_removes_previous_tc_rules(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = "cid1"
        node.cluster = SimpleNamespace(
            network_topology=SimpleNamespace(
                build_tc_commands=lambda name: [], rack_networks={"r1": {}, "r2": {}}
            )
        )
        scripts = []
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._nsenter_net_run",
            lambda pid, cmd: scripts.append(cmd[-1]) or SimpleNamespace(returncode=0, stderr=""),
        )

        node._apply_tc_rules()  # e.g. a reloaded cluster whose shaping was zeroed

        assert scripts == [f"tc qdisc del dev {scylla_podman_cluster_module._net_interface()} root 2>/dev/null || true"]
        node.cluster.network_topology.rack_networks = {"r1": {}}
        node._apply_tc_rules()  # single rack: never shaped, no nsenter
        assert len(scripts) == 1

    def test_remove_stops_log_manager(self, monkeypatch):
        """Full cluster remove() must stop the log manager, otherwise each
        cluster leaks its `podman logs -f` streams."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.network_topology = SimpleNamespace(destroy_networks=lambda: None)
        cluster.nodes = OrderedDict(
            node1=SimpleNamespace(name="node1", _detach_container=lambda: [])
        )

        stopped = {"log_manager": False}
        cluster._log_manager = SimpleNamespace(
            stop_all=lambda: stopped.__setitem__("log_manager", True)
        )

        monkeypatch.setattr(
            "ccmlib.cluster.Cluster.remove", lambda self, **kwargs: None
        )

        cluster.remove()

        assert stopped["log_manager"] is True

    def test_remove_tolerates_missing_log_manager(self, monkeypatch):
        """remove() must not crash when populate() never ran and
        _log_manager is still None."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.network_topology = None
        cluster.nodes = OrderedDict()
        cluster._log_manager = None

        monkeypatch.setattr(
            "ccmlib.cluster.Cluster.remove", lambda self, **kwargs: None
        )

        cluster.remove()  # should not raise


class TestPodmanClusterBatchRemove:
    """Unit tests for _batch_remove_nodes(): batched `podman rm` instead of
    one subprocess per node, with per-node fallback on batch failure."""

    def _make_cluster_and_nodes(self, count):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        nodes = OrderedDict()
        for i in range(1, count + 1):
            name = f"node{i}"
            nodes[name] = SimpleNamespace(
                name=name,
                _detach_container=lambda cid=f"cid{i}": [cid, f"podman-{cid}"],
                _is_safe_remove_target=lambda target: True,
            )
        cluster.nodes = nodes
        return cluster

    def test_name_fallback_skips_container_that_is_not_ours(self, monkeypatch):
        from ccmlib import scylla_podman_cluster as spc

        node = object.__new__(spc.ScyllaPodmanNode)
        node.podman_name = "ccm-c-node1"
        node.local_yaml_path = "/ccm/c/node1/conf"
        mounts = {"ccm-c-node1": [{"Source": "/other/node1/conf"}]}
        monkeypatch.setattr(spc, "_inspect_container", lambda n: {"Mounts": mounts[n]})
        assert node._is_safe_remove_target("cid1")
        assert not node._is_safe_remove_target("ccm-c-node1")
        mounts["ccm-c-node1"] = [{"Source": "/ccm/c/node1/conf"}]
        assert node._is_safe_remove_target("ccm-c-node1")

    def test_batch_remove_calls_remove_containers_once_with_all_targets(self):
        cluster = self._make_cluster_and_nodes(3)
        calls = []
        fake_client = SimpleNamespace(
            remove_containers=lambda ids, **kw: calls.append((ids, kw)) or []
        )
        cluster.get_container_client = lambda: fake_client

        cluster._batch_remove_nodes(cluster.nodes.values())

        assert len(calls) == 1
        ids, kwargs = calls[0]
        assert set(ids) == {"cid1", "cid2", "cid3"}
        assert kwargs == {"force": True, "volumes": True, "chunk_size": 10}

    def test_batch_remove_falls_back_to_podman_name_on_failure(self):
        cluster = self._make_cluster_and_nodes(2)
        fallback_calls = []
        fake_client = SimpleNamespace(
            remove_containers=lambda ids, **kw: ["cid1"],  # cid1's batch entry failed
            get_container_status=lambda target: "running",
            remove_container=lambda target, **kw: fallback_calls.append(target),
        )
        cluster.get_container_client = lambda: fake_client

        cluster._batch_remove_nodes(cluster.nodes.values())

        # Only the failed node is retried, primary target first.
        assert fallback_calls == ["cid1"]

    def test_batch_remove_skips_target_the_batch_already_removed(self):
        cluster = self._make_cluster_and_nodes(1)
        fake_client = SimpleNamespace(
            remove_containers=lambda ids, **kw: list(ids),
            remove_container=lambda *a, **kw: (_ for _ in ()).throw(
                ContainerClientError("Error: no container with ID cid1 found: no such container")
            ),
        )
        cluster.get_container_client = lambda: fake_client
        assert cluster._batch_remove_nodes(cluster.nodes.values()) == set()

    def test_batch_remove_failed_inspect_is_not_removal(self):
        cluster = self._make_cluster_and_nodes(1)
        fake_client = SimpleNamespace(
            remove_containers=lambda ids, **kw: list(ids),
            get_container_status=lambda target: None,  # inspect failed
            remove_container=lambda *a, **kw: (_ for _ in ()).throw(ContainerClientError("timeout")),
        )
        cluster.get_container_client = lambda: fake_client
        assert cluster._batch_remove_nodes(cluster.nodes.values()) == {"node1"}

    def test_batch_remove_retries_name_when_primary_fails(self):
        cluster = self._make_cluster_and_nodes(1)
        calls = []

        def rm(target, **kw):
            calls.append(target)
            if target == "cid1":
                raise ContainerClientError("boom")

        fake_client = SimpleNamespace(
            remove_containers=lambda ids, **kw: list(ids),
            get_container_status=lambda target: "running",
            remove_container=rm,
        )
        cluster.get_container_client = lambda: fake_client
        cluster._batch_remove_nodes(cluster.nodes.values())
        assert calls == ["cid1", "podman-cid1"]

    def test_batch_remove_logs_error_when_all_targets_fail(self, monkeypatch, caplog):
        cluster = self._make_cluster_and_nodes(1)
        fake_client = SimpleNamespace(
            remove_containers=lambda ids, **kw: list(ids),
            get_container_status=lambda target: "running",
            remove_container=lambda target, **kw: (_ for _ in ()).throw(
                ContainerClientError("boom")
            ),
        )
        cluster.get_container_client = lambda: fake_client

        with caplog.at_level(logging.ERROR):
            cluster._batch_remove_nodes(cluster.nodes.values())

        assert any("Failed to remove container for node1" in r.message for r in caplog.records)

    def test_batch_remove_with_no_nodes_is_noop(self):
        cluster = self._make_cluster_and_nodes(0)
        cluster.get_container_client = lambda: (_ for _ in ()).throw(
            AssertionError("should not need a client when there are no nodes")
        )

        cluster._batch_remove_nodes(cluster.nodes.values())  # should not raise

    def test_batch_remove_skips_client_when_nodes_have_no_targets(self):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.nodes = OrderedDict(
            node1=SimpleNamespace(name="node1", _detach_container=lambda: [])
        )
        cluster.get_container_client = lambda: (_ for _ in ()).throw(
            AssertionError("should not need a client when no node has a target")
        )

        cluster._batch_remove_nodes(cluster.nodes.values())  # should not raise


class TestPodmanClusterCreateNetworks:
    def test_create_networks_refuses_live_foreign_owner_collision(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import PodmanNetworkTopology

        topo = PodmanNetworkTopology(
            cluster_name="testcluster",
            topology=OrderedDict([("dc1", OrderedDict([("rack1", 1)]))]),
        )

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._inspect_network",
            lambda name: {
                "labels": {"org.scylladb.ccm-owner-pid": str(os.getpid() + 1)},
                "containers": {"abc": {"name": "some-live-container"}},
            },
        )

        with pytest.raises(RuntimeError, match="containers still attached"):
            topo.create_networks()

    def _topo(self):
        from ccmlib.scylla_podman_cluster import PodmanNetworkTopology

        return PodmanNetworkTopology(
            cluster_name="testcluster",
            topology=OrderedDict([("dc1", OrderedDict([("rack1", 1)]))]),
        )

    def _foreign_net(self, monkeypatch, alive):
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._inspect_network",
            lambda name: {"labels": {"org.scylladb.ccm-owner-pid": str(os.getpid() + 1)}, "containers": {}},
        )
        monkeypatch.setattr("ccmlib.scylla_podman_cluster._pid_is_alive", lambda pid: alive)

    def test_create_networks_refuses_unattached_network_of_live_owner(self, monkeypatch):
        self._foreign_net(monkeypatch, alive=True)
        with pytest.raises(RuntimeError, match="owned by live process"):
            self._topo().create_networks()

    def test_destroy_networks_skips_unattached_network_of_live_owner(self, monkeypatch):
        self._foreign_net(monkeypatch, alive=True)
        client = SimpleNamespace(remove_network=lambda *a, **k: pytest.fail("must not remove"))
        monkeypatch.setattr("ccmlib.scylla_podman_cluster._get_podman_client", lambda: client)
        self._topo().destroy_networks()

    def test_destroy_networks_removes_unattached_network_of_dead_owner(self, monkeypatch):
        self._foreign_net(monkeypatch, alive=False)
        removed = []
        client = SimpleNamespace(remove_network=lambda name, **k: removed.append(name))
        monkeypatch.setattr("ccmlib.scylla_podman_cluster._get_podman_client", lambda: client)
        self._topo().destroy_networks()
        assert len(removed) == 1


class TestPodmanNetInterface:
    def test_invalid_interface_fails_at_use_not_import(self, monkeypatch):
        monkeypatch.setattr(scylla_podman_cluster_module, "CONTAINER_NET_INTERFACE", "bad name;rm")
        with pytest.raises(ValueError, match="CCM_PODMAN_NET_INTERFACE"):
            scylla_podman_cluster_module._net_interface()


class TestPodmanContainerCreate:
    def test_create_container_uses_documented_ip_flags(self, monkeypatch, tmp_path):
        from ccmlib.scylla_podman_cluster import PODMAN_RESOURCE_OWNER_LABEL
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = None
        node.podman_name = "ccm-test-node1"
        node.base_data_path = "/var/lib/scylla"
        node.local_yaml_path = "/tmp/node1-conf"
        node.share_directories = []
        node._log_manager = None
        node.network_interfaces = {
            "storage": ("127.0.0.1", 7000),
            "binary": ("127.0.0.1", 9042),
        }
        node.cluster = SimpleNamespace(
            podman_image="docker.io/scylladb/scylla:2026.1",
            network_topology=SimpleNamespace(
                create_networks=lambda: None,
                get_node_network=lambda node_name: "ccm-testcluster-dc1-rack1",
                build_tc_commands=lambda node_name: [],
                rack_networks={},
            ),
            nodelist=lambda: [
                SimpleNamespace(
                    name="node1", network_interfaces={"storage": ("10.89.1.1", 7000)}
                )
            ],
            seeds=[SimpleNamespace(
                name="node1",
                network_interfaces={"storage": ("10.89.1.1", 7000)},
            )],
        )

        calls = []

        def fake_run(cmd, **kwargs):
            calls.append(cmd)
            if cmd[:2] == ["podman", "run"]:
                return SimpleNamespace(returncode=0, stdout="container123\n", stderr="")
            if cmd[:3] == ["podman", "exec", "container123"]:
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.common.wait_for",
            lambda func, timeout, step: True,
        )
        monkeypatch.setattr(node, "_prepare_bind_mounts", lambda: None)
        monkeypatch.setattr(node, "_get_rack_ip", lambda: "10.89.1.1")
        monkeypatch.setattr(node, "read_scylla_yaml", lambda: {})
        monkeypatch.setattr(node, "get_path", lambda: str(tmp_path / "node1"))
        monkeypatch.setattr(node, "_scylla_service_name", lambda: "scylla")
        monkeypatch.setattr(node, "_jmx_service_name", lambda: None)
        monkeypatch.setattr(node, "service_stop", lambda service_name: None)
        monkeypatch.setattr(node, "_setup_routes", lambda: None)

        node.create_container([])

        run_cmd = next(cmd for cmd in calls if cmd[:2] == ["podman", "run"])
        assert "--network" in run_cmd
        network_idx = run_cmd.index("--network")
        assert run_cmd[network_idx + 1] == "ccm-testcluster-dc1-rack1"
        assert "--ip" in run_cmd
        ip_idx = run_cmd.index("--ip")
        assert run_cmd[ip_idx + 1] == "10.89.1.1"
        assert f"{PODMAN_RESOURCE_OWNER_LABEL}={os.getpid()}" in run_cmd
        assert not any(":ip=" in part for part in run_cmd)

    def test_create_container_clears_supervisor_cache_when_recreating(self, monkeypatch, tmp_path):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = "dead-container"
        node.podman_name = "ccm-test-node1"
        node.base_data_path = "/usr/lib/scylla"
        node.local_yaml_path = "/tmp/node1-conf"
        node.share_directories = []
        node._log_manager = None
        node.network_interfaces = {
            "storage": ("127.0.0.1", 7000),
            "binary": ("127.0.0.1", 9042),
        }
        node._cached_supervisor_programs = {"scylla-server"}
        node.cluster = SimpleNamespace(
            podman_image="docker.io/scylladb/scylla:2026.1",
            network_topology=SimpleNamespace(
                create_networks=lambda: None,
                get_node_network=lambda node_name: "ccm-testcluster-dc1-rack1",
                build_tc_commands=lambda node_name: [],
                rack_networks={},
            ),
            nodelist=lambda: [
                SimpleNamespace(
                    name="node1", network_interfaces={"storage": ("10.89.1.1", 7000)}
                )
            ],
            seeds=[SimpleNamespace(
                name="node1",
                network_interfaces={"storage": ("10.89.1.1", 7000)},
            )],
        )

        def fake_run(cmd, **kwargs):
            # Only the stale-container status check (by container ID) should
            # report "exited". The by-name lookup used by
            # _remove_named_container_if_safe() to check for a reusable
            # container must fall through to "not found" (empty stdout) so
            # it doesn't trip the resource-ownership-label checks.
            if cmd[:3] == ["podman", "inspect", "dead-container"]:
                return SimpleNamespace(
                    returncode=0,
                    stdout='[{"State": {"Status": "exited"}, "Config": {"Labels": '
                    '{"org.scylladb.ccm-owner-pid": "%d"}}}]' % os.getpid(),
                    stderr="",
                )
            if cmd[:2] == ["podman", "run"]:
                return SimpleNamespace(returncode=0, stdout="container123\n", stderr="")
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.common.wait_for",
            lambda func, timeout, step: True,
        )
        monkeypatch.setattr(node, "_prepare_bind_mounts", lambda: None)
        monkeypatch.setattr(node, "_get_rack_ip", lambda: "10.89.1.1")
        monkeypatch.setattr(node, "read_scylla_yaml", lambda: {})
        monkeypatch.setattr(node, "get_path", lambda: str(tmp_path / "node1"))
        monkeypatch.setattr(node, "_scylla_service_name", lambda: "scylla")
        monkeypatch.setattr(node, "_jmx_service_name", lambda: None)
        monkeypatch.setattr(node, "service_stop", lambda service_name: None)
        monkeypatch.setattr(node, "_setup_routes", lambda: None)

        node.create_container([])

        assert node._cached_supervisor_programs is None

    def _restart_node(self, monkeypatch, label_hash):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = "c1"
        node.local_yaml_path = "/tmp/node1-conf"
        node._log_manager = None
        node._cached_supervisor_programs = {"x"}
        node.cluster = SimpleNamespace(
            podman_image="img",
            network_topology=None,  # stops create_container right after the recreate check
            seeds=[SimpleNamespace(name="node1", network_interfaces={"storage": ("10.0.0.1", 7000)})],
        )
        removed = []
        client = SimpleNamespace(
            get_container_status=lambda cid: "running",
            get_container_labels=lambda cid: {
                "org.scylladb.ccm-args-hash": label_hash or node._container_spec(["--smp", "2"])[2]
            },
            inspect_container=lambda cid: {
                "State": {"Status": "running"},
                "Config": {"Labels": {"org.scylladb.ccm-owner-pid": str(os.getpid())}},
            },
            remove_container=lambda cid, **kw: removed.append(cid),
        )
        monkeypatch.setattr("ccmlib.scylla_podman_cluster._get_podman_client", lambda: client)
        return node, removed

    def test_create_container_keeps_running_container_when_args_unchanged(self, monkeypatch):
        node, removed = self._restart_node(monkeypatch, None)
        node.create_container(["--smp", "2"])
        assert removed == []
        assert node.pid == "c1"

    def test_create_container_survives_one_transient_inspect_failure(self, monkeypatch):
        node, removed = self._restart_node(monkeypatch, None)
        from ccmlib.scylla_podman_cluster import _get_podman_client

        client = _get_podman_client()
        answers = iter([None, "running"])
        client.get_container_status = lambda cid: next(answers)
        node.create_container(["--smp", "2"])
        assert removed == []
        assert node.pid == "c1"

    def test_create_container_recreates_when_args_changed(self, monkeypatch):
        node, removed = self._restart_node(monkeypatch, None)
        with pytest.raises(RuntimeError, match="network topology"):
            node.create_container(["--smp", "4"])
        assert removed == ["c1"]
        assert node.pid is None

    def test_create_container_recreates_container_without_env(self, monkeypatch):
        import hashlib, json
        # Hash as computed before the container env joined the spec.
        old_hash = hashlib.sha256(json.dumps(["img", ["--smp", "2"], None]).encode()).hexdigest()
        node, removed = self._restart_node(monkeypatch, old_hash)
        with pytest.raises(RuntimeError, match="network topology"):
            node.create_container(["--smp", "2"])
        assert removed == ["c1"]

    def test_create_container_reuses_live_current_process_container(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = None
        node.podman_name = "ccm-test-node1"
        node.base_data_path = "/usr/lib/scylla"
        node.local_yaml_path = "/tmp/node1-conf"
        node.share_directories = []
        node.log_thread = None
        # Stale caches from a prior container; reuse path must reset these.
        node._cached_supervisor_programs = {"stale-program"}
        node._cached_nodetool_support = {"stale": True}
        node.network_interfaces = {
            "storage": ("127.0.0.1", 7000),
            "binary": ("127.0.0.1", 9042),
        }
        node.cluster = SimpleNamespace(
            podman_image="docker.io/scylladb/scylla:2026.1",
            network_topology=SimpleNamespace(
                get_node_network=lambda node_name: "ccm-testcluster-dc1-rack1",
            ),
            nodelist=lambda: [
                SimpleNamespace(
                    name="node1", network_interfaces={"storage": ("10.89.1.1", 7000)}
                )
            ],
            seeds=[SimpleNamespace(
                name="node1",
                network_interfaces={"storage": ("10.89.1.1", 7000)},
            )],
        )

        monkeypatch.setattr(node, "_get_rack_ip", lambda: "10.89.1.1")
        monkeypatch.setattr(node, "read_scylla_yaml", lambda: {})
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._remove_named_container_if_safe",
            lambda name, allow_reuse_current_running=False, **kw: {
                "Id": "container123",
                "State": {"Status": "running"},
                "Config": {"Labels": {
                    "org.scylladb.ccm-args-hash": node._container_spec([])[2],
                }},
            },
        )

        node.create_container([])

        assert node.pid == "container123"
        assert node.network_interfaces["storage"] == ("10.89.1.1", 7000)
        assert node._cached_supervisor_programs is None
        assert node._cached_nodetool_support == {}

    def test_create_container_refuses_live_foreign_name_collision(self, monkeypatch):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.pid = None
        node.podman_name = "ccm-test-node1"
        node.base_data_path = "/usr/lib/scylla"
        node.local_yaml_path = "/tmp/node1-conf"
        node.share_directories = []
        node.log_thread = None
        node.network_interfaces = {
            "storage": ("127.0.0.1", 7000),
            "binary": ("127.0.0.1", 9042),
        }
        node.cluster = SimpleNamespace(
            podman_image="docker.io/scylladb/scylla:2026.1",
            network_topology=SimpleNamespace(
                create_networks=lambda: None,
                get_node_network=lambda node_name: "ccm-testcluster-dc1-rack1",
            ),
            nodelist=lambda: [
                SimpleNamespace(
                    name="node1", network_interfaces={"storage": ("10.89.1.1", 7000)}
                )
            ],
            seeds=[SimpleNamespace(
                name="node1",
                network_interfaces={"storage": ("10.89.1.1", 7000)},
            )],
        )

        monkeypatch.setattr(node, "_get_rack_ip", lambda: "10.89.1.1")
        monkeypatch.setattr(node, "read_scylla_yaml", lambda: {})
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._remove_named_container_if_safe",
            lambda *args, **kwargs: (_ for _ in ()).throw(
                RuntimeError("owned by live process 4242")
            ),
        )

        with pytest.raises(RuntimeError, match="owned by live process 4242"):
            node.create_container([])


class TestRemoveContainerOwnMount:
    @staticmethod
    def _info(mount_src):
        return {
            "Id": "cid1",
            "State": {"Status": "running"},
            "Config": {"Labels": {"org.scylladb.ccm-owner-pid": str(os.getpid() + 1)}},
            "Mounts": [{"Source": mount_src}],
        }

    def test_foreign_pid_with_own_mount_is_removed(self, monkeypatch, tmp_path):
        conf = tmp_path / "conf"
        conf.mkdir()
        link = tmp_path / "link"
        link.symlink_to(conf)
        removed = []
        monkeypatch.setattr(scylla_podman_cluster_module, "_inspect_container",
                            lambda n: self._info(str(conf)))
        monkeypatch.setattr(
            scylla_podman_cluster_module, "_get_podman_client",
            lambda: SimpleNamespace(remove_container=lambda n, **kw: removed.append(n)),
        )
        scylla_podman_cluster_module._remove_named_container_if_safe(
            "cid1", allow_remove_current_running=True, own_mount=str(link)
        )
        assert removed == ["cid1"]

    def test_foreign_pid_with_own_mount_is_reused(self, monkeypatch, tmp_path):
        info = self._info(str(tmp_path))
        monkeypatch.setattr(scylla_podman_cluster_module, "_inspect_container", lambda n: info)
        assert scylla_podman_cluster_module._remove_named_container_if_safe(
            "n", allow_reuse_current_running=True, own_mount=str(tmp_path)
        ) is info

    def test_foreign_pid_without_matching_mount_raises(self, monkeypatch, tmp_path):
        monkeypatch.setattr(scylla_podman_cluster_module, "_inspect_container",
                            lambda n: self._info("/somewhere/else"))
        with pytest.raises(RuntimeError, match="Refusing to remove running container"):
            scylla_podman_cluster_module._remove_named_container_if_safe(
                "n", allow_remove_current_running=True, own_mount=str(tmp_path)
            )


class TestPodmanConftestCleanup:
    def test_prune_stale_resources_keeps_live_owner_resources(self, monkeypatch):
        from tests import conftest

        run_calls = []

        def fake_run(cmd, stdout=None, stderr=None, text=False, timeout=None):
            run_calls.append(cmd)
            if cmd[:4] == ["podman", "ps", "-a", "--format"]:
                return SimpleNamespace(
                    returncode=0,
                    stdout='[{"Names":["ccm-live"],"State":"running","Labels":{"org.scylladb.ccm-owner-pid":"111","org.scylladb.ccm-test-session":"pytest"}},{"Names":["ccm-dead"],"State":"running","Labels":{"org.scylladb.ccm-owner-pid":"222","org.scylladb.ccm-test-session":"pytest"}}]',
                    stderr="",
                )
            if cmd[:4] == ["podman", "network", "ls", "--format"]:
                return SimpleNamespace(
                    returncode=0,
                    stdout='[{"name":"ccm-live-net","labels":{"org.scylladb.ccm-owner-pid":"111","org.scylladb.ccm-test-session":"pytest"}},{"name":"ccm-dead-net","labels":{"org.scylladb.ccm-owner-pid":"222","org.scylladb.ccm-test-session":"pytest"}}]',
                    stderr="",
                )
            if cmd[:3] == ["podman", "network", "inspect"]:
                if cmd[-1] == "ccm-dead-net":
                    return SimpleNamespace(
                        returncode=0,
                        stdout='[{"containers":{"abc":{"name":"ccm-dead"}}}]',
                        stderr="",
                    )
                return SimpleNamespace(
                    returncode=0,
                    stdout='[{"containers":{"xyz":{"name":"ccm-live"}}}]',
                    stderr="",
                )
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr(conftest, "run", fake_run)
        monkeypatch.setattr(conftest, "_pid_is_alive", lambda pid: pid == 111)
        monkeypatch.setattr(conftest, "_THIS_TEST_SESSION_ID", "pytest")

        conftest._prune_stale_ccm_podman_resources()

        assert ["podman", "rm", "-f", "ccm-dead"] in run_calls
        assert ["podman", "network", "rm", "-f", "ccm-dead-net"] in run_calls
        assert ["podman", "rm", "-f", "ccm-live"] not in run_calls
        assert ["podman", "network", "rm", "-f", "ccm-live-net"] not in run_calls

    def test_prune_stale_resources_ignores_unlabeled_resources(self, monkeypatch):
        from tests import conftest

        run_calls = []

        def fake_run(cmd, stdout=None, stderr=None, text=False, timeout=None):
            run_calls.append(cmd)
            if cmd[:4] == ["podman", "ps", "-a", "--format"]:
                return SimpleNamespace(
                    returncode=0,
                    stdout='[{"Names":["ccm-unlabeled"],"State":"exited","Labels":{}}]',
                    stderr="",
                )
            if cmd[:4] == ["podman", "network", "ls", "--format"]:
                return SimpleNamespace(
                    returncode=0,
                    stdout='[{"name":"ccm-unlabeled-net","labels":{}}]',
                    stderr="",
                )
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr(conftest, "run", fake_run)
        monkeypatch.setattr(conftest, "_pid_is_alive", lambda pid: False)

        conftest._prune_stale_ccm_podman_resources()

        assert ["podman", "rm", "-f", "ccm-unlabeled"] not in run_calls
        assert ["podman", "network", "rm", "-f", "ccm-unlabeled-net"] not in run_calls

    def test_podman_cluster_fixture_removes_cluster_on_start_failure(self, monkeypatch):
        from tests import conftest

        removed = {"called": False}

        class FakeCluster:
            def set_configuration_options(self, values):
                pass

            def populate(self, nodes):
                pass

            def start(self, wait_for_binary_proto=True):
                raise RuntimeError("boom")

            def remove(self):
                removed["called"] = True

        monkeypatch.setattr(
            conftest, "ScyllaPodmanCluster", lambda *args, **kwargs: FakeCluster()
        )
        monkeypatch.setattr(conftest.shutil, "which", lambda name: "/usr/bin/podman")

        fixture = conftest.podman_topology_cluster.__wrapped__("/tmp/testdir", "tid")
        with pytest.raises(RuntimeError, match="boom"):
            next(fixture)
        assert removed["called"]


class TestPodmanNodeRemoveAndStatus:
    """Unit tests for remove(), service_status(), kill(), and __update_status() interaction."""

    def _make_node(self):
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        class TestableScyllaPodmanNode(ScyllaPodmanNode):
            @property
            def api_port(self):
                return 10000

        node = object.__new__(TestableScyllaPodmanNode)
        node.name = "node1"
        node.pid = "abc123"
        node._log_manager = None
        node.status = SimpleNamespace()  # placeholder
        node._cached_nodetool_support = {}
        node._cached_supervisor_programs = {"scylla"}  # supervisord image unless a test says otherwise
        return node

    def test_grep_log_and_mark_log_start_the_log_stream(self, monkeypatch):
        from ccmlib.node import Node

        node = self._make_node()
        started = []
        node._ensure_log_stream = lambda: started.append(1)
        monkeypatch.setattr(Node, "grep_log", lambda self, *a, **k: [])
        monkeypatch.setattr(Node, "mark_log", lambda self, *a, **k: 0)
        node.grep_log("x")
        node.mark_log()
        assert len(started) == 2

    def test_detach_container_invalidates_status_cache(self):
        node = self._make_node()
        node._last_status_check = time.time()
        node._detach_container()
        assert node._last_status_check == 0.0

    def test_do_stop_moves_decommissioned_node_to_down(self):
        from ccmlib.node import Status

        node = self._make_node()
        node.status = Status.DECOMMISSIONED
        node._jmx_service_name = lambda: None
        node._scylla_service_name = lambda: "scylla"
        node.service_stop = lambda name: None
        node._update_config = lambda: None
        node.do_stop()
        assert node.status == Status.DOWN

    def test_remove_clears_pid_before_podman_rm(self, monkeypatch):
        """Verify that remove() sets self.pid = None before calling podman rm.

        This ordering prevents __update_status() from exec-ing into a removed container.
        """
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = self._make_node()

        call_order = []
        original_pid = node.pid

        def fake_run(cmd, **kwargs):
            call_order.append(("run", cmd, node.pid))
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)

        node.remove()

        # pid should be None after remove
        assert node.pid is None
        # podman rm should have been called (first try succeeds, no fallback)
        assert len(call_order) == 1
        run_entry = call_order[0]
        assert "podman" in run_entry[1]
        assert original_pid in run_entry[1]
        # pid was already None when podman rm was called
        assert run_entry[2] is None

    def test_remove_with_none_pid_is_noop(self, monkeypatch):
        """Verify remove() doesn't crash when pid is already None."""
        node = self._make_node()
        node.pid = None
        calls = []
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.run",
            lambda *a, **kw: calls.append(1) or SimpleNamespace(returncode=0),
        )
        node.remove()
        assert calls == []  # no podman rm should have been called

    def test_remove_stops_log_stream(self, monkeypatch):
        """Verify remove() stops the log stream via the log manager."""
        node = self._make_node()
        stopped = {"called": False}
        node._log_manager = SimpleNamespace(
            stop_stream=lambda cid: stopped.__setitem__("called", True)
        )
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.run",
            lambda *a, **kw: SimpleNamespace(returncode=0),
        )
        node.remove()
        assert stopped["called"]

    def test_service_status_returns_down_when_pid_is_none(self):
        """Verify service_status() returns 'DOWN' when container is gone."""
        node = self._make_node()
        node.pid = None
        assert node.service_status("scylla") == "DOWN"

    def test_service_status_returns_status_on_success(self, monkeypatch):
        """Verify service_status() parses supervisorctl output correctly."""
        node = self._make_node()
        monkeypatch.setattr(
            "ccmlib.container_client.run",
            lambda *a, **kw: SimpleNamespace(
                returncode=0, stdout="scylla RUNNING pid 123, uptime 0:01:00", stderr=""
            ),
        )
        assert node.service_status("scylla") == "RUNNING"

    def test_service_status_returns_down_on_failure(self, monkeypatch):
        """Verify service_status() returns 'DOWN' on exec failure."""
        node = self._make_node()
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.run",
            lambda *a, **kw: SimpleNamespace(
                returncode=1, stdout="", stderr="no such container"
            ),
        )
        assert node.service_status("scylla") == "DOWN"

    def test_service_status_handles_unexpected_output(self, monkeypatch):
        """Verify service_status() doesn't crash on short/unexpected output."""
        node = self._make_node()
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.run",
            lambda *a, **kw: SimpleNamespace(returncode=0, stdout="scylla", stderr=""),
        )
        # Only one word in output — can't parse status, should return "DOWN", not crash
        assert node.service_status("scylla") == "DOWN"

    def test_kill_with_none_pid_is_noop(self, monkeypatch):
        """Verify kill() doesn't crash when pid is None."""
        node = self._make_node()
        node.pid = None
        calls = []
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.run",
            lambda *a, **kw: (
                calls.append(1) or SimpleNamespace(returncode=0, stdout="", stderr="")
            ),
        )
        node.kill(9)
        assert calls == []

    def test_kill_sends_signal_to_correct_pid(self, monkeypatch):
        """Verify kill() gets service PID then sends signal without shell."""
        node = self._make_node()
        calls = []

        def fake_run(cmd, **kwargs):
            calls.append(cmd)
            if "supervisorctl" in cmd and "pid" in cmd:
                return SimpleNamespace(returncode=0, stdout="42\n", stderr="")
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        # Need _scylla_service_name to work
        monkeypatch.setattr(node, "_scylla_service_name", lambda: "scylla")

        node.kill(15)

        # First call: supervisorctl pid scylla
        assert "supervisorctl" in calls[0]
        assert "pid" in calls[0]
        # Second call: bash -c "kill -15 42" (kill is a shell builtin, not a binary)
        assert "bash" in calls[1]
        assert "-c" in calls[1]
        kill_arg = calls[1][-1]
        assert "kill" in kill_arg
        assert "-15" in kill_arg
        assert "42" in kill_arg

    def test_kill_handles_signal_enum(self, monkeypatch):
        """Verify kill() works with signal.Signals enum values (Python 3.11+ compat)."""
        node = self._make_node()
        calls = []

        def fake_run(cmd, **kwargs):
            calls.append(cmd)
            if "supervisorctl" in cmd and "pid" in cmd:
                return SimpleNamespace(returncode=0, stdout="42\n", stderr="")
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        monkeypatch.setattr(node, "_scylla_service_name", lambda: "scylla")

        node.kill(signal.SIGTERM)

        kill_arg = calls[1][-1]
        # Must produce "kill -15 42", not "kill -Signals.SIGTERM 42"
        assert "-15" in kill_arg
        assert "42" in kill_arg

    def test_nodetool_raises_when_pid_is_none(self):
        """Verify nodetool() raises RuntimeError when container is gone."""
        node = self._make_node()
        node.pid = None
        with pytest.raises(RuntimeError, match="no running container"):
            node.nodetool("status")

    def test_nodetool_dispatches_supported_command(self, monkeypatch):
        """Verify nodetool command is dispatched with correct args via
        ``get_tool``."""
        node = self._make_node()
        run_calls = []

        def fake_do_run_nodetool(cmd, capture_output, wait, timeout, verbose):
            run_calls.append(cmd)
            return "ok", ""

        monkeypatch.setattr(node, "_do_run_nodetool", fake_do_run_nodetool)

        assert node.nodetool("status") == ("ok", "")
        assert node.nodetool("status") == ("ok", "")

        assert len(run_calls) == 2
        assert run_calls[0] == [
            "podman", "exec", "-i", "abc123", "nodetool",
            "-h", "localhost", "-p", "10000", "status",
        ]

    def test_service_start_raises_on_failure(self, monkeypatch):
        """Verify failed supervisor start does not silently continue."""
        node = self._make_node()
        calls = []
        run_kwargs = []

        def fake_run(cmd, **kw):
            calls.append(cmd)
            run_kwargs.append(kw)
            # First call is service_status() — return STOPPED so no clear needed
            if len(calls) == 1:
                return SimpleNamespace(returncode=0, stdout="scylla STOPPED", stderr="")
            # Second call is supervisorctl start — fail
            return SimpleNamespace(returncode=1, stdout="", stderr="boom")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        with pytest.raises(RuntimeError, match="failed to start.*boom"):
            node.service_start("scylla")

        assert run_kwargs[1]["universal_newlines"] is True

    def test_service_start_clears_fatal_before_start(self, monkeypatch):
        """Verify service_start() clears FATAL state before starting."""
        node = self._make_node()
        calls = []

        def fake_run(cmd, **kw):
            calls.append(cmd)
            if len(calls) == 1:
                # service_status returns FATAL
                return SimpleNamespace(returncode=0, stdout="scylla FATAL", stderr="")
            # clear and start both succeed
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        node.service_start("scylla")

        # Should have 3 calls: status, clear, start
        assert len(calls) == 3
        assert "status" in calls[0][-1] or calls[0] == [
            "podman",
            "exec",
            "abc123",
            "supervisorctl",
            "status",
            "scylla",
        ]
        assert calls[1] == [
            "podman",
            "exec",
            "abc123",
            "supervisorctl",
            "clear",
            "scylla",
        ]
        assert calls[2] == [
            "podman",
            "exec",
            "abc123",
            "supervisorctl",
            "start",
            "scylla",
        ]

    def test_wait_until_stopped_does_not_call_os_kill(self, monkeypatch):
        """Verify wait_until_stopped doesn't try os.kill on a container ID string."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode
        from ccmlib.node import Status

        node = self._make_node()
        node.status = Status.UP
        node._cached_supervisor_programs = None  # discovery uses up the first (RUNNING) reply
        call_count = {"status": 0}

        def fake_run(cmd, **kw):
            call_count["status"] += 1
            # After first check, report as stopped
            if call_count["status"] >= 2:
                return SimpleNamespace(returncode=0, stdout="scylla STOPPED", stderr="")
            return SimpleNamespace(
                returncode=0, stdout="scylla RUNNING pid 42, uptime 0:01:00", stderr=""
            )

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        # Stub out _update_config since it needs a full cluster/filesystem
        monkeypatch.setattr(ScyllaPodmanNode, "_update_config", lambda self: None)
        # Should not raise, and should not try os.kill on a string pid
        node.wait_until_stopped(wait_seconds=5)
        assert not node.is_running()

    def test_no_supervisord_image_uses_container_lifecycle(self, monkeypatch):
        """Images without supervisord (scylla is PID 1): status/stop/kill map to the container."""
        node = self._make_node()
        node._cached_supervisor_programs = None
        calls = []
        state = {"status": "running"}

        def fake_run(cmd, **kw):
            calls.append(cmd)
            if cmd[1] == "exec":
                return SimpleNamespace(returncode=127, stdout="", stderr="executable file `supervisorctl` not found")
            if cmd[1] == "inspect":
                return SimpleNamespace(returncode=0, stdout=state["status"] + "\n", stderr="")
            if cmd[1] == "stop":
                state["status"] = "exited"
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)

        assert node.service_status("scylla") == "RUNNING"
        node.kill(15)
        assert ["podman", "kill", "-s", "15", "abc123"] in calls
        node.service_stop("scylla")
        assert ["podman", "stop", "-t", "900", "abc123"] in calls
        assert node.service_status("scylla") == "EXITED"
        # supervisorctl absence is probed once, not on every call
        assert sum(c[1] == "exec" for c in calls) == 1

    def test_failed_supervisor_probe_is_not_treated_as_absence(self, monkeypatch):
        """Only exit 127 (supervisorctl missing) switches to container-level control."""
        node = self._make_node()
        node._cached_supervisor_programs = None
        monkeypatch.setattr(
            "ccmlib.container_client.run",
            lambda *a, **kw: SimpleNamespace(returncode=125, stdout="", stderr="database is locked"),
        )
        assert node._uses_supervisor()
        assert node._cached_supervisor_programs is None  # retried on the next call

    def test_no_supervisord_stop_raises_when_container_keeps_running(self, monkeypatch):
        node = self._make_node()
        node._cached_supervisor_programs = set()
        monkeypatch.setattr(
            "ccmlib.container_client.run",
            lambda cmd, **kw: SimpleNamespace(
                returncode=0 if cmd[1] == "inspect" else 1, stdout="running\n", stderr="boom"
            ),
        )
        with pytest.raises(RuntimeError, match="failed to stop"):
            node.service_stop("scylla")

    def test_late_127_switches_to_container_path(self, monkeypatch):
        """A transient discovery failure must not leave stop/status reading 127 as DOWN."""
        node = self._make_node()
        node._cached_supervisor_programs = None
        replies = iter([
            SimpleNamespace(returncode=125, stdout="", stderr="database is locked"),  # discovery
            SimpleNamespace(returncode=0, stdout="running\n", stderr=""),  # inspect: keep supervisor path
            SimpleNamespace(returncode=127, stdout="", stderr="not found"),  # supervisorctl status
            SimpleNamespace(returncode=0, stdout="running\n", stderr=""),  # podman inspect
        ])
        monkeypatch.setattr("ccmlib.container_client.run", lambda *a, **kw: next(replies))
        assert node.service_status("scylla") == "RUNNING"
        assert node._cached_supervisor_programs == set()

    def test_get_tool_runs_offline_container_when_stopped(self, monkeypatch, tmp_path):
        node = self._make_node()
        node._update_config = lambda: None
        node._cached_supervisor_programs = set()
        node.cluster = SimpleNamespace(podman_image="img:tag")
        node.local_yaml_path = str(tmp_path / "conf")
        node.share_directories = ["data"]
        node.base_data_path = "/usr/lib/scylla"
        node.get_path = lambda: str(tmp_path)
        monkeypatch.setattr(
            "ccmlib.container_client.run",
            lambda *a, **kw: SimpleNamespace(returncode=0, stdout="exited\n", stderr=""),
        )
        cmd = node.get_tool("sstableverify")
        assert cmd[1:3] == ["run", "--rm"]
        assert cmd[cmd.index("--entrypoint") + 1] == "sstableverify"
        assert f"{tmp_path}/data:/usr/lib/scylla/data:z" in cmd
        assert "/tmp:/tmp" in cmd
        assert cmd[cmd.index("-e") + 1] == "TMPDIR=/var/tmp"  # same env as the node container
        assert f"org.scylladb.ccm-owner-pid={os.getpid()}" in cmd  # session cleanup can find it
        assert cmd[-1] == "img:tag"

    def test_unhandled_signal_to_pid1_warns(self, monkeypatch, caplog):
        node = self._make_node()
        node._cached_supervisor_programs = set()
        monkeypatch.setattr(
            "ccmlib.container_client.run",
            lambda *a, **kw: SimpleNamespace(returncode=0, stdout="", stderr=""),
        )
        node.kill(signal.SIGQUIT)
        assert "drops it" in caplog.text
        caplog.clear()
        node.kill(signal.SIGABRT)  # seastar's re-raise is dropped too
        assert "drops it" in caplog.text
        caplog.clear()
        node.kill(signal.SIGKILL)
        node.kill(signal.SIGTERM)
        assert "drops it" not in caplog.text

    def test_do_stop_drains_log_without_supervisor(self, monkeypatch):
        node = self._make_node()
        node._cached_supervisor_programs = set()
        node._stop_scylla = lambda gently: None
        node.logfilename = lambda: "/x/system.log"
        calls = []
        node._log_manager = SimpleNamespace(
            drain_stream=lambda cid, path: calls.append(("drain", cid, path)),
            stop_stream=lambda cid: calls.append(("stop", cid)),
        )
        node.do_stop()
        assert calls == [("drain", node.pid, "/x/system.log")]

    def test_reopened_stopped_node_uses_container_path(self, monkeypatch, tmp_path):
        """A fresh ccm process can't exec-probe a stopped container; tools must still run offline."""
        node = self._make_node()
        node._update_config = lambda: None
        node._cached_supervisor_programs = None
        node.cluster = SimpleNamespace(podman_image="img:tag")
        node.local_yaml_path = str(tmp_path / "conf")
        node.share_directories = []
        node.base_data_path = "/usr/lib/scylla"
        node.get_path = lambda: str(tmp_path)

        def fake_run(cmd, **kw):
            if cmd[1] == "exec":
                return SimpleNamespace(returncode=125, stdout="", stderr="container state improper")
            return SimpleNamespace(returncode=0, stdout="exited\n", stderr="")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        assert node.service_status("scylla") == "EXITED"
        assert node.get_tool("sstableverify")[1] == "run"

    def test_unknown_status_neither_skips_stop_nor_runs_offline(self, monkeypatch):
        from ccmlib.node import Status

        node = self._make_node()
        node._update_config = lambda: None
        node._cached_supervisor_programs = set()
        calls = []

        def fake_run(cmd, **kw):
            calls.append(cmd)
            return SimpleNamespace(returncode=125, stdout="", stderr="database is locked")

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        assert node.service_status("scylla") == "UNKNOWN"
        assert node.get_tool("sstableverify")[1] == "exec"  # never beside a maybe-running scylla
        with pytest.raises(RuntimeError, match="failed to stop"):
            node.service_stop("scylla")
        assert any(c[1] == "stop" for c in calls)
        node.status, node._last_status_check = Status.UP, 0.0
        assert node.is_running()  # unknown keeps the last known status

    def test_removed_container_is_down_and_stop_is_skipped(self, monkeypatch):
        node = self._make_node()
        node._cached_supervisor_programs = set()
        calls = []

        def fake_run(cmd, **kw):
            calls.append(cmd)
            return SimpleNamespace(returncode=125, stdout="", stderr='Error: no such container "abc123"')

        monkeypatch.setattr("ccmlib.container_client.run", fake_run)
        assert node.service_status("scylla") == "DOWN"
        node.service_stop("scylla")
        assert not any(c[1] == "stop" for c in calls)

    def test_get_tool_on_up_node_skips_inspect(self, monkeypatch):
        from ccmlib.node import Status

        node = self._make_node()
        node._cached_supervisor_programs = set()
        node.status = Status.UP
        node._last_status_check = time.time()
        calls = []
        monkeypatch.setattr("ccmlib.container_client.run", lambda cmd, **kw: calls.append(cmd))
        assert node.get_tool("nodetool")[1] == "exec"
        assert calls == []

    def test_get_tool_on_killed_decommissioned_node_runs_offline(self, monkeypatch, tmp_path):
        from ccmlib.node import Status

        node = self._make_node()
        node._update_config = lambda: None
        node._cached_supervisor_programs = set()
        node.status = Status.DECOMMISSIONED
        node.cluster = SimpleNamespace(podman_image="img:tag")
        node.local_yaml_path = str(tmp_path / "conf")
        node.share_directories = []
        node.base_data_path = "/usr/lib/scylla"
        node.get_path = lambda: str(tmp_path)
        monkeypatch.setattr(
            "ccmlib.container_client.run",
            lambda *a, **kw: SimpleNamespace(returncode=0, stdout="exited\n", stderr=""),
        )
        assert node.get_tool("sstableverify")[1] == "run"

    def test_update_config_persists_zero_initial_token(self, tmp_path):
        """A valid token value of 0 must survive node.conf persistence."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode
        from ccmlib.node import Status

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.status = Status.DOWN
        node.auto_bootstrap = False
        node.network_interfaces = {
            "storage": ("10.0.0.1", 7000),
            "binary": ("10.0.0.1", 9042),
        }
        node.jmx_port = "7199"
        node.pid = "container123"
        node.podman_name = "ccm-test-node1"
        node.initial_token = 0
        node.remote_debug_port = "0"
        node.data_center = None
        node.rack = None
        node.workload = None
        node.get_path = lambda: str(tmp_path)

        node._update_config()

        with open(tmp_path / "node.conf") as f:
            data = YAML().load(f)

        assert data["initial_token"] == 0


class TestPodmanClusterFactoryLoad:
    def test_load_restores_log_level_and_topology_without_rewriting_config(
        self, monkeypatch
    ):
        from ccmlib.cluster_factory import ClusterFactory

        with tempfile.TemporaryDirectory() as tmpdir:
            cluster_dir = os.path.join(tmpdir, "podman-cluster")
            os.mkdir(cluster_dir)
            cluster_conf = os.path.join(cluster_dir, "cluster.conf")
            original_data = {
                "name": "podman-cluster",
                "nodes": [],
                "seeds": [],
                "partitioner": None,
                "config_options": {},
                "dse_config_options": {},
                "log_level": "DEBUG",
                "use_vnodes": False,
                "id": 0,
                "ipprefix": None,
                "docker_image": "docker.io/scylladb/scylla:2026.1",
                "network_topology": {
                    "cluster_name": "podman-cluster",
                    "topology": {"DC1": {"RAC1": 1}},
                    "inter_rack_delay_ms": 1,
                    "inter_dc_delay_ms": 40,
                    "packet_loss_percent": 0.0,
                    "subnet_prefix": "10.89",
                },
            }
            with open(cluster_conf, "w") as f:
                YAML().dump(original_data, f)

            monkeypatch.setattr(
                "ccmlib.cluster_factory.Node.load",
                lambda cluster_path, node_name, cluster: None,
            )

            cluster = ClusterFactory.load(tmpdir, "podman-cluster")

            assert getattr(cluster, "_Cluster__log_level") == "DEBUG"
            assert cluster.network_topology is not None
            assert cluster.network_topology.inter_dc_delay_ms == 40

            with open(cluster_conf, "r") as f:
                loaded_data = YAML().load(f)

            assert loaded_data == original_data


# ============================================================================
# Integration tests (require podman and a ScyllaDB image)
# ============================================================================


@pytest.mark.network_topology
class TestScyllaPodmanCluster:
    """Integration tests for a multi-DC podman cluster.

    These tests use the `podman_topology_cluster` fixture from conftest.py which creates:
    - DC1: RAC1 (1 node), RAC2 (1 node)
    - DC2: RAC1 (1 node)

    IMPORTANT: Tests are numbered (test_01 through test_09) and MUST run in
    order.  Later tests depend on state created by earlier ones (e.g. test_05
    reads data inserted by test_04; test_07 restarts the node stopped by
    test_06).  Do not use pytest-randomly or reorder these tests.
    """

    @staticmethod
    def parse_nodetool_status(lines):
        """Parse output of nodetool status into a list of node info dicts."""
        keys = ["status", "address"]
        nodes_statuses = []
        line_re = re.compile(
            r"(?P<status>[UNDJ]{2}?)\s+(?P<address>[\d]{1,3}\.[\d]{1,3}\.[\d]{1,3}\.[\d]{1,3}?)\s"
        )
        for line in lines:
            node_status = {}
            res = line_re.search(line)
            if res:
                for key in keys:
                    node_status[key] = res[key]
                nodes_statuses.append(node_status)
        return nodes_statuses

    def test_01_cluster_topology(self, podman_topology_cluster):
        """Verify nodes are correctly assigned to DCs and racks."""
        nodes = podman_topology_cluster.nodelist()
        assert len(nodes) == 3

        topo = podman_topology_cluster.network_topology
        assert topo is not None
        prefix = topo.subnet_prefix

        # Verify IP assignments
        assert topo.get_node_ip("node1") == f"{prefix}.1.1"  # DC1/RAC1
        assert topo.get_node_ip("node2") == f"{prefix}.2.1"  # DC1/RAC2
        assert topo.get_node_ip("node3") == f"{prefix}.3.1"  # DC2/RAC1

    def test_02_all_nodes_up(self, podman_topology_cluster):
        """Verify all nodes are running."""
        for node in podman_topology_cluster.nodelist():
            assert node.is_running(), f"Node {node.name} is not running"

    def test_03_nodetool_status(self, podman_topology_cluster):
        """Verify nodetool status shows all nodes as UN."""
        node1 = podman_topology_cluster.nodelist()[0]
        status, error = node1.nodetool("status")
        assert error == ""
        nodes_statuses = self.parse_nodetool_status(status.splitlines())
        assert len(nodes_statuses) == 3
        assert all(node["status"] == "UN" for node in nodes_statuses), (
            f"Not all nodes are UN: {nodes_statuses}"
        )

    @pytest.fixture(scope="class")
    @classmethod
    def test_ks_data(cls, podman_topology_cluster):
        """Create test_ks.test with one row, so each CQL test can run on its own."""
        podman_topology_cluster.nodelist()[0].run_cqlsh(
            """
            CREATE KEYSPACE IF NOT EXISTS test_ks
            WITH replication = {
                'class': 'NetworkTopologyStrategy',
                'dc1': 2,
                'dc2': 1
            };
            USE test_ks;
            CREATE TABLE IF NOT EXISTS test (key int PRIMARY KEY, value text);
            INSERT INTO test (key, value) VALUES (1, 'hello');
            """
        )

    def test_04_cqlsh(self, podman_topology_cluster, test_ks_data):
        """Verify CQL operations work across the cluster."""
        node1 = podman_topology_cluster.nodelist()[0]
        rv = node1.run_cqlsh("SELECT * FROM test_ks.test", return_output=True)
        assert "hello" in rv[0], f"Expected 'hello' in output, got: {rv[0]}"
        assert rv[1] == ""

    def test_05_cross_dc_query(self, podman_topology_cluster, test_ks_data):
        """Verify queries work from a node in DC2 after data was written in DC1."""
        node3 = podman_topology_cluster.nodelist()[2]  # DC2/RAC1
        rv = node3.run_cqlsh(
            "SELECT * FROM test_ks.test WHERE key = 1",
            return_output=True,
        )
        assert "hello" in rv[0], f"Cross-DC read failed: {rv[0]}"

    def test_06_stop_and_start_node(self, podman_topology_cluster):
        """Verify a node can be stopped and restarted."""
        node2 = podman_topology_cluster.nodelist()[1]  # DC1/RAC2

        node2.stop(gently=True)
        assert not node2.is_running()

        node2.start(wait_for_binary_proto=True)
        assert node2.is_running()

    def test_07_stop_ungently(self, podman_topology_cluster):
        """Verify ungraceful stop (kill -9) works."""
        node2 = podman_topology_cluster.nodelist()[1]  # DC1/RAC2

        node2.stop(gently=False)
        node2.start(wait_for_binary_proto=True)
        assert node2.is_running()

    def test_08_network_isolation(self, podman_topology_cluster):
        """Verify nodes are on different podman networks per rack, and that
        the advertised tc/netem latency rules are actually installed.

        Checking network names alone would pass even if `_apply_tc_rules()`
        silently failed (it only logs a warning on failure -- see
        ScyllaPodmanNode._apply_tc_rules), so also inspect each node's live
        qdisc state via `tc qdisc show`.
        """
        topo = podman_topology_cluster.network_topology
        # Each rack should have its own network
        networks = set()
        for node in podman_topology_cluster.nodelist():
            networks.add(topo.get_node_network(node.name))
        assert len(networks) == 3, f"Expected 3 distinct networks, got {networks}"

        checked_any_netem = False
        for node in podman_topology_cluster.nodelist():
            expected_commands = topo.build_tc_commands(node.name)
            if not any("netem" in cmd for cmd in expected_commands):
                # This node has no foreign rack/DC subnets to shape (for
                # example the only rack in its DC with no other DCs) --
                # nothing to verify for it.
                continue
            checked_any_netem = True
            host_pid = _get_container_host_pid(node.pid)
            res = _nsenter_net_run(
                node.pid,
                ["tc", "qdisc", "show", "dev", CONTAINER_NET_INTERFACE],
                host_pid=host_pid,
            )
            assert res.returncode == 0, (
                f"tc qdisc show failed on {node.name}: {res.stderr}"
            )
            assert "netem" in res.stdout, (
                f"Expected a netem qdisc on {node.name} (dev {CONTAINER_NET_INTERFACE}) "
                f"but none was found; tc qdisc show output: {res.stdout!r}"
            )
        assert checked_any_netem, (
            "No node in this topology has foreign rack/DC subnets to shape; "
            "test fixture topology may have changed -- update this test"
        )


    def test_09_is_podman(self, podman_topology_cluster):
        """Verify cluster and nodes report as podman."""
        assert podman_topology_cluster.is_podman()
        assert podman_topology_cluster.is_docker()  # is_docker() returns True for compat
        for node in podman_topology_cluster.nodelist():
            assert node.is_podman()

    def test_10_cql_reachable_from_rootless_netns(self, podman_topology_cluster):
        """The documented client path: node IPs are reachable from podman's rootless netns."""
        for node in podman_topology_cluster.nodelist():
            ip = node.network_interfaces["binary"][0]
            result = subprocess.run(
                ["podman", "unshare", "--rootless-netns", "python3", "-c",
                 f"import socket; socket.create_connection(({ip!r}, 9042), 5)"],
                capture_output=True, text=True, timeout=30,
            )
            assert result.returncode == 0, f"{node.name} {ip}:9042: {result.stderr}"



# ============================================================================
# Unit tests for CPU pinning feature (no podman required)
# ============================================================================


class TestCpuPinning:
    """Unit tests for CPU pinning assignment, Scylla arg injection,
    podman arg injection, and io_properties generation."""

    def _make_cluster_with_nodes(
        self, monkeypatch, num_nodes=3, smp=2, pinning=True, host_cpus=16
    ):
        """Helper: build a ScyllaPodmanCluster with mocked nodes for pinning tests."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.name = "test-pinning"
        cluster.podman_image = "scylladb/scylla:latest"
        cluster.pinning = pinning
        cluster._cpu_assignments = {}
        cluster.network_topology = None
        cluster.inter_rack_delay_ms = 1
        cluster.inter_dc_delay_ms = 50
        cluster.packet_loss_percent = 0.0

        # Build fake nodes
        nodes = OrderedDict()
        for i in range(1, num_nodes + 1):
            node = SimpleNamespace(
                name=f"node{i}",
                smp=lambda _smp=smp: _smp,
            )
            nodes[f"node{i}"] = node
        cluster.nodes = nodes

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.host_cpu_count",
            lambda: host_cpus,
        )
        monkeypatch.setattr(os, "sched_getaffinity", lambda pid: set(range(host_cpus)))
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._find_available_cpus",
            lambda allowed, own_containers=(): (allowed, {}),
        )
        return cluster

    def test_find_available_cpus_skips_other_containers(self, monkeypatch):
        from ccmlib import scylla_podman_cluster as mod

        client = SimpleNamespace(running_container_cpusets=lambda: {
            "other": "0-1,4", "mine": "2,3",
        })
        monkeypatch.setattr(mod, "_get_podman_client", lambda: client)
        assert mod._find_available_cpus(list(range(8)), own_containers={"mine"}) == (
            [5, 6, 7], {"mine": [2, 3]}
        )

    def test_compute_assignments_keeps_running_nodes_cpus(self, monkeypatch):
        cluster = self._make_cluster_with_nodes(monkeypatch, num_nodes=2, smp=2, host_cpus=8)
        cluster.nodes["node1"].podman_name = "c1"
        # node1 still runs on CPUs 0-1 even though the free pool now starts there
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._find_available_cpus",
            lambda allowed, own_containers=(): ([c for c in allowed if c >= 2], {"c1": [0, 1]}),
        )
        cluster._compute_cpu_assignments()
        assert cluster._cpu_assignments == {"node1": [0, 1], "node2": [2, 3]}

    def test_compute_assignments_avoids_busy_cpus(self, monkeypatch):
        cluster = self._make_cluster_with_nodes(monkeypatch, num_nodes=2, smp=2, host_cpus=8)
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._find_available_cpus",
            lambda allowed, own_containers=(): ([c for c in allowed if c >= 4], {}),
        )
        cluster._compute_cpu_assignments()
        assert cluster._cpu_assignments == {"node1": [4, 5], "node2": [6, 7]}

    def test_compute_assignments_honors_affinity(self, monkeypatch):
        cluster = self._make_cluster_with_nodes(monkeypatch, num_nodes=2, smp=2, host_cpus=8)
        monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {8, 9, 10, 11})
        cluster._compute_cpu_assignments()
        assert cluster._cpu_assignments == {"node1": [8, 9], "node2": [10, 11]}

    def test_compute_assignments_basic(self, monkeypatch):
        """3 nodes x 2 smp on a 16-core host -> 3 non-overlapping pairs."""
        cluster = self._make_cluster_with_nodes(
            monkeypatch, num_nodes=3, smp=2, host_cpus=16
        )
        cluster._compute_cpu_assignments()
        assert cluster.pinning is True
        assert cluster._cpu_assignments == {
            "node1": [0, 1],
            "node2": [2, 3],
            "node3": [4, 5],
        }

    def test_compute_assignments_exact_fit(self, monkeypatch):
        """4 nodes x 4 smp on a 16-core host -> exact fit, still valid."""
        cluster = self._make_cluster_with_nodes(
            monkeypatch, num_nodes=4, smp=4, host_cpus=16
        )
        cluster._compute_cpu_assignments()
        assert cluster.pinning is True
        assert len(cluster._cpu_assignments) == 4
        # Verify no overlap
        all_cpus = []
        for cpus in cluster._cpu_assignments.values():
            all_cpus.extend(cpus)
        assert len(all_cpus) == len(set(all_cpus)) == 16

    def test_compute_assignments_uses_each_node_smp(self, monkeypatch):
        """Assignments must follow each node's actual smp(), not node1's only."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.name = "test-pinning"
        cluster.podman_image = "scylladb/scylla:latest"
        cluster.pinning = True
        cluster._cpu_assignments = {}
        cluster.network_topology = None
        cluster.inter_rack_delay_ms = 1
        cluster.inter_dc_delay_ms = 50
        cluster.packet_loss_percent = 0.0
        cluster.nodes = OrderedDict(
            [
                ("node1", SimpleNamespace(name="node1", smp=lambda: 1)),
                ("node2", SimpleNamespace(name="node2", smp=lambda: 3)),
                ("node3", SimpleNamespace(name="node3", smp=lambda: 2)),
            ]
        )

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.host_cpu_count",
            lambda: 16,
        )
        monkeypatch.setattr(os, "sched_getaffinity", lambda pid: set(range(16)))

        cluster._compute_cpu_assignments()

        assert cluster._cpu_assignments == {
            "node1": [0],
            "node2": [1, 2, 3],
            "node3": [4, 5],
        }

    def test_compute_assignments_insufficient_cpus(self, monkeypatch):
        """5 nodes x 4 smp on a 16-core host -> unpinned now, but pinning stays enabled."""
        cluster = self._make_cluster_with_nodes(
            monkeypatch, num_nodes=5, smp=4, host_cpus=16
        )
        cluster._compute_cpu_assignments()
        assert cluster.pinning is True
        assert cluster._cpu_assignments == {}

    def test_compute_assignments_not_implemented(self, monkeypatch):
        """If host_cpu_count() raises NotImplementedError, pinning disabled."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = self._make_cluster_with_nodes(
            monkeypatch, num_nodes=2, smp=2, host_cpus=8
        )
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster.host_cpu_count",
            lambda: (_ for _ in ()).throw(NotImplementedError),
        )
        cluster._compute_cpu_assignments()
        assert cluster.pinning is False
        assert cluster._cpu_assignments == {}

    def test_compute_assignments_empty_cluster(self, monkeypatch):
        """No nodes -> empty assignments, pinning remains True."""
        cluster = self._make_cluster_with_nodes(
            monkeypatch, num_nodes=0, smp=2, host_cpus=16
        )
        cluster._compute_cpu_assignments()
        assert cluster._cpu_assignments == {}

    def test_pinning_scylla_args_injects_cpuset_removes_overprovisioned(
        self, monkeypatch, tmp_path
    ):
        """When pinned, --cpuset is added, --overprovisioned is removed."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.cluster = SimpleNamespace(_cpu_assignments={"node1": [4, 5]})
        node.local_yaml_path = str(tmp_path)

        input_args = [
            "--smp",
            "2",
            "--memory",
            "1G",
            "--overprovisioned",
            "1",
            "--developer-mode",
            "1",
        ]
        result = node._pinning_scylla_args(input_args)

        assert "--cpuset" in result
        cpuset_idx = result.index("--cpuset")
        assert result[cpuset_idx + 1] == "4,5"
        assert "--overprovisioned" not in result
        assert "--io-setup" in result
        io_idx = result.index("--io-setup")
        assert result[io_idx + 1] == "0"
        assert "--io-properties-file" in result

    def test_pinning_scylla_args_does_not_mutate_input(self, monkeypatch, tmp_path):
        """The original args list is not modified."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.cluster = SimpleNamespace(_cpu_assignments={"node1": [0, 1]})
        node.local_yaml_path = str(tmp_path)

        original = ["--smp", "2", "--overprovisioned", "1"]
        original_copy = list(original)
        node._pinning_scylla_args(original)
        assert original == original_copy

    def test_pinning_scylla_args_noop_when_not_pinned(self, monkeypatch):
        """When not pinned, args pass through unchanged."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.cluster = SimpleNamespace(_cpu_assignments={})

        input_args = ["--smp", "2", "--overprovisioned", "1"]
        result = node._pinning_scylla_args(input_args)
        assert result is input_args  # same object, not a copy

    def test_pinning_scylla_args_replaces_existing_io_setup(
        self, monkeypatch, tmp_path
    ):
        """If --io-setup is already in args, its value is replaced with 0."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.cluster = SimpleNamespace(_cpu_assignments={"node1": [0]})
        node.local_yaml_path = str(tmp_path)

        input_args = ["--io-setup", "1", "--overprovisioned", "1"]
        result = node._pinning_scylla_args(input_args)
        io_idx = result.index("--io-setup")
        assert result[io_idx + 1] == "0"
        assert result.count("--io-setup") == 1

    def test_pinning_scylla_args_replaces_io_properties(self, tmp_path):
        """A user --io-properties-file/--io-properties can't override the generated file."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.name = "node1"
        node.cluster = SimpleNamespace(_cpu_assignments={"node1": [0]})
        node.local_yaml_path = str(tmp_path)

        input_args = ["--io-properties-file", "/host/io.yaml", "--io-properties=x",
                      "--cpuset", "--smp", "1"]
        result = node._pinning_scylla_args(input_args)
        assert result == ["--smp", "1", "--cpuset", "0", "--io-setup", "0",
                          "--io-properties-file", "/etc/scylla/io_properties.yaml"]

    def test_write_io_properties(self, tmp_path):
        """io_properties.yaml is written with correct structure and values."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.local_yaml_path = str(tmp_path)
        node.base_data_path = "/usr/lib/scylla"

        path = node._write_io_properties(4)

        assert os.path.exists(path)
        yaml = YAML()
        with open(path) as f:
            data = yaml.load(f)
        assert "disks" in data
        assert len(data["disks"]) == 1
        disk = data["disks"][0]
        assert disk["mountpoint"] == "/usr/lib/scylla"
        assert disk["read_iops"] == 400000  # 100k * 4
        assert disk["write_iops"] == 400000
        assert disk["read_bandwidth"] == 1073741824 * 4
        assert disk["write_bandwidth"] == 1073741824 * 4

    def test_write_io_properties_single_cpu(self, tmp_path):
        """io_properties.yaml for a single CPU has base values."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        node = object.__new__(ScyllaPodmanNode)
        node.local_yaml_path = str(tmp_path)
        node.base_data_path = "/usr/lib/scylla"

        path = node._write_io_properties(1)
        yaml = YAML()
        with open(path) as f:
            data = yaml.load(f)
        disk = data["disks"][0]
        assert disk["mountpoint"] == "/usr/lib/scylla"
        assert disk["read_iops"] == 100000
        assert disk["write_iops"] == 100000

    def test_pinning_persisted_in_config(self, monkeypatch, tmp_path):
        """The pinning flag is saved in cluster.conf."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.name = "test-pinning"
        cluster.podman_image = "scylladb/scylla:latest"
        cluster.pinning = True
        cluster._cpu_assignments = {}
        cluster.network_topology = None
        cluster.partitioner = None
        cluster._config_options = {}
        cluster._dse_config_options = {}
        cluster.use_vnodes = False
        cluster.id = 0
        cluster.ipprefix = "127.0.0."
        cluster.nodes = OrderedDict()
        cluster.seeds = []
        cluster.inter_rack_delay_ms = 1
        cluster.inter_dc_delay_ms = 40
        cluster.packet_loss_percent = 0.0
        cluster.monitoring_enabled = False
        cluster.monitoring_dir = None
        cluster.grafana_port = 3000
        cluster.prometheus_port = 9090
        cluster.alertmanager_port = 9093
        cluster.monitoring_alertmanager = True

        monkeypatch.setattr(cluster, "get_path", lambda: str(tmp_path))

        cluster._update_config()

        yaml = YAML()
        with open(tmp_path / "cluster.conf") as f:
            data = yaml.load(f)
        assert data["pinning"] is True
        # shaping options persist even before populate() creates a topology
        assert data["inter_dc_delay_ms"] == 40

    def test_pinning_false_persisted_in_config(self, monkeypatch, tmp_path):
        """Pinning=False is also saved (not omitted)."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanCluster

        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.name = "test-no-pinning"
        cluster.podman_image = "scylladb/scylla:latest"
        cluster.pinning = False
        cluster._cpu_assignments = {}
        cluster.network_topology = None
        cluster.partitioner = None
        cluster._config_options = {}
        cluster._dse_config_options = {}
        cluster.use_vnodes = False
        cluster.id = 0
        cluster.ipprefix = "127.0.0."
        cluster.nodes = OrderedDict()
        cluster.seeds = []
        cluster.inter_rack_delay_ms = 1
        cluster.inter_dc_delay_ms = 40
        cluster.packet_loss_percent = 0.0
        cluster.monitoring_enabled = False
        cluster.monitoring_dir = None
        cluster.grafana_port = 3000
        cluster.prometheus_port = 9090
        cluster.alertmanager_port = 9093
        cluster.monitoring_alertmanager = True

        monkeypatch.setattr(cluster, "get_path", lambda: str(tmp_path))

        cluster._update_config()

        yaml = YAML()
        with open(tmp_path / "cluster.conf") as f:
            data = yaml.load(f)
        assert data["pinning"] is False

    def test_filter_args_passes_io_properties_file(self):
        """--io-properties-file is in the whitelist and passes through filter_args."""
        from ccmlib.scylla_podman_cluster import ScyllaPodmanNode

        args = ["--smp", "2", "--io-properties-file", "/etc/scylla/io_properties.yaml"]
        result = ScyllaPodmanNode.filter_args(args)
        assert "--io-properties-file" in result
        idx = result.index("--io-properties-file")
        assert result[idx + 1] == "/etc/scylla/io_properties.yaml"


class TestImageConfCache:
    """Unit tests for the cluster-level image config cache.

    Verifies that _get_image_conf_cache_dir() triggers _extract_image_conf
    exactly once regardless of how many nodes call update_yaml(), and that
    each node gets its own populated conf directory copied from the cache.
    """

    def test_extract_called_once_for_multiple_nodes(self, monkeypatch, tmp_path):
        """_extract_image_conf is called once even when N nodes call the real update_yaml().

        Drives the actual ScyllaPodmanNode.update_yaml() rather than reimplementing
        its guard inline, so a regression in the wiring would be caught here.
        """
        # Build a minimal cluster stub
        cluster_dir = str(tmp_path / "cluster")
        os.makedirs(cluster_dir, exist_ok=True)
        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.podman_image = "docker.io/scylladb/scylla:test"
        cluster._image_conf_cache_lock = threading.Lock()
        cluster.get_path = lambda: cluster_dir
        cluster.network_topology = None

        extract_calls = []

        def fake_extract(image, dest_dir):
            extract_calls.append(image)
            os.makedirs(dest_dir, exist_ok=True)
            with open(os.path.join(dest_dir, "scylla.yaml"), "w") as f:
                f.write("cluster_name: test\n")

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._extract_image_conf", fake_extract
        )
        # Stub out the parent's update_yaml and the per-node yaml customisation
        # that needs a full ScyllaNode setup (seeds, tokens, data dirs, etc.).
        # We only want to exercise the cache-lookup wiring inside
        # ScyllaPodmanNode.update_yaml.
        monkeypatch.setattr(ScyllaNode, "update_yaml", lambda self: None)
        monkeypatch.setattr(ScyllaPodmanNode, "read_scylla_yaml", lambda self: {})
        monkeypatch.setattr(ScyllaPodmanNode, "_get_rack_ip", lambda self: "127.0.0.1")

        # Drive the real update_yaml() for three nodes.
        for i in range(1, 4):
            node_dir = str(tmp_path / f"node{i}")
            node_conf_dir = os.path.join(node_dir, "conf")
            os.makedirs(node_conf_dir, exist_ok=True)

            node = object.__new__(ScyllaPodmanNode)
            node.cluster = cluster
            node.local_yaml_path = node_conf_dir
            node.name = f"node{i}"
            node.base_data_path = "/usr/lib/scylla"
            node.network_interfaces = {
                "storage": ("127.0.0.1", 7000),
                "binary": ("127.0.0.1", 9042),
            }
            node.get_path = lambda nd=node_dir: nd

            node.update_yaml()

        assert len(extract_calls) == 1, (
            f"_extract_image_conf should be called exactly once, got {len(extract_calls)}"
        )

    def test_each_node_gets_own_copy_of_conf(self, monkeypatch, tmp_path):
        """Each node's conf dir is populated independently from the cache."""
        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.podman_image = "docker.io/scylladb/scylla:test"
        cluster._image_conf_cache_lock = threading.Lock()
        cluster.get_path = lambda: str(tmp_path / "cluster")
        os.makedirs(str(tmp_path / "cluster"), exist_ok=True)

        def fake_extract(image, dest_dir):
            os.makedirs(dest_dir, exist_ok=True)
            with open(os.path.join(dest_dir, "scylla.yaml"), "w") as f:
                f.write("cluster_name: shared-template\n")
            with open(os.path.join(dest_dir, "cassandra-rackdc.properties"), "w") as f:
                f.write("dc=dc1\nrack=RAC1\n")

        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._extract_image_conf", fake_extract
        )

        node_conf_dirs = []
        for i in range(1, 4):
            node_conf_dir = str(tmp_path / f"node{i}" / "conf")
            os.makedirs(node_conf_dir, exist_ok=True)
            cache = cluster._get_image_conf_cache_dir()
            _copy_conf_dir(cache, node_conf_dir)
            node_conf_dirs.append(node_conf_dir)

        # Every node should have its own scylla.yaml
        for conf_dir in node_conf_dirs:
            assert os.path.exists(os.path.join(conf_dir, "scylla.yaml"))
            assert os.path.exists(os.path.join(conf_dir, "cassandra-rackdc.properties"))

        # They must be separate files (mutating one shouldn't affect another)
        with open(os.path.join(node_conf_dirs[0], "scylla.yaml"), "w") as f:
            f.write("cluster_name: modified-by-node1\n")
        with open(os.path.join(node_conf_dirs[1], "scylla.yaml")) as f:
            content = f.read()
        assert "shared-template" in content, "node2's yaml was unexpectedly modified"

    def test_copy_conf_dir_skips_escaping_symlinks(self, tmp_path):
        src, dst = tmp_path / "src", tmp_path / "dst"
        src.mkdir()
        (src / "scylla.yaml.orig").write_text("a: 1\n")
        (src / "scylla.yaml").symlink_to("/etc/passwd")
        (src / "up.yaml").symlink_to("../outside.yaml")
        (src / "local.yaml").symlink_to("scylla.yaml.orig")
        _copy_conf_dir(str(src), str(dst))
        assert not os.path.lexists(dst / "scylla.yaml")
        assert not os.path.lexists(dst / "up.yaml")
        assert os.readlink(dst / "local.yaml") == "scylla.yaml.orig"

    def test_cache_is_not_repopulated_on_second_populate(self, monkeypatch, tmp_path):
        """If the cache already has scylla.yaml, _extract_image_conf is not called again."""
        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.podman_image = "docker.io/scylladb/scylla:test"
        cluster._image_conf_cache_lock = threading.Lock()
        cluster_dir = str(tmp_path / "cluster")
        os.makedirs(cluster_dir, exist_ok=True)
        cluster.get_path = lambda: cluster_dir

        # Pre-populate the cache (simulates a prior populate() run)
        cache_dir = os.path.join(cluster_dir, "_image_conf_cache")
        os.makedirs(cache_dir, exist_ok=True)
        with open(os.path.join(cache_dir, "scylla.yaml"), "w") as f:
            f.write("cluster_name: pre-existing\n")

        extract_calls = []
        monkeypatch.setattr(
            "ccmlib.scylla_podman_cluster._extract_image_conf",
            lambda image, dest_dir: extract_calls.append(image),
        )

        result = cluster._get_image_conf_cache_dir()

        assert extract_calls == [], "_extract_image_conf must not be called when cache exists"
        assert result == cache_dir


class TestEncryptionOptionsRemap:
    """enable_ssl()/enable_internode_ssl() write cert/key paths at the cluster
    level, outside anything bind-mounted into a node's container.
    ScyllaPodmanNode.update_yaml() must copy those files into this node's own
    keys/ dir (which IS mounted) and rewrite the paths to be container-internal,
    for both client and internode (server) encryption options.
    """

    def _make_node(self, tmp_path, cluster):
        node_dir = str(tmp_path / "node1")
        node_conf_dir = os.path.join(node_dir, "conf")
        os.makedirs(node_conf_dir, exist_ok=True)
        # scylla.yaml must already exist so update_yaml() skips the cache-copy step.
        with open(os.path.join(node_conf_dir, "scylla.yaml"), "w") as f:
            f.write("cluster_name: test\n")

        node = object.__new__(ScyllaPodmanNode)
        node.cluster = cluster
        node.local_yaml_path = node_conf_dir
        node.name = "node1"
        node.base_data_path = "/usr/lib/scylla"
        node.network_interfaces = {
            "storage": ("127.0.0.1", 7000),
            "binary": ("127.0.0.1", 9042),
        }
        node.get_path = lambda: node_dir
        return node

    def _make_cluster(self):
        cluster = object.__new__(ScyllaPodmanCluster)
        cluster.podman_image = "docker.io/scylladb/scylla:test"
        cluster._image_conf_cache_lock = threading.Lock()
        cluster.network_topology = None
        return cluster

    def test_client_encryption_options_certs_are_remapped(self, monkeypatch, tmp_path):
        cert_path = str(tmp_path / "ccm_node.pem")
        key_path = str(tmp_path / "ccm_node.key")
        for p in (cert_path, key_path):
            with open(p, "w") as f:
                f.write("dummy")

        monkeypatch.setattr(ScyllaNode, "update_yaml", lambda self: None)
        monkeypatch.setattr(
            ScyllaPodmanNode, "read_scylla_yaml",
            lambda self: {"client_encryption_options": {
                "enabled": True, "certificate": cert_path, "keyfile": key_path,
            }},
        )
        monkeypatch.setattr(ScyllaPodmanNode, "_get_rack_ip", lambda self: "127.0.0.1")

        node = self._make_node(tmp_path, self._make_cluster())
        node.update_yaml()

        keys_dir = os.path.join(node.get_path(), "keys")
        assert os.path.exists(os.path.join(keys_dir, "ccm_node.pem"))
        assert os.path.exists(os.path.join(keys_dir, "ccm_node.key"))

        with open(os.path.join(node.get_conf_dir(), "scylla.yaml")) as f:
            written = YAML().load(f)
        opts = written["client_encryption_options"]
        assert opts["certificate"] == "/usr/lib/scylla/keys/ccm_node.pem"
        assert opts["keyfile"] == "/usr/lib/scylla/keys/ccm_node.key"

    def test_server_encryption_options_still_remapped(self, monkeypatch, tmp_path):
        """Regression guard for the pre-existing internode-SSL remap."""
        cert_path = str(tmp_path / "internode-ccm_node.pem")
        key_path = str(tmp_path / "internode-ccm_node.key")
        for p in (cert_path, key_path):
            with open(p, "w") as f:
                f.write("dummy")

        monkeypatch.setattr(ScyllaNode, "update_yaml", lambda self: None)
        monkeypatch.setattr(
            ScyllaPodmanNode, "read_scylla_yaml",
            lambda self: {"server_encryption_options": {
                "internode_encryption": "all", "certificate": cert_path, "keyfile": key_path,
            }},
        )
        monkeypatch.setattr(ScyllaPodmanNode, "_get_rack_ip", lambda self: "127.0.0.1")

        node = self._make_node(tmp_path, self._make_cluster())
        node.update_yaml()

        keys_dir = os.path.join(node.get_path(), "keys")
        assert os.path.exists(os.path.join(keys_dir, "internode-ccm_node.pem"))
        assert os.path.exists(os.path.join(keys_dir, "internode-ccm_node.key"))

        with open(os.path.join(node.get_conf_dir(), "scylla.yaml")) as f:
            written = YAML().load(f)
        opts = written["server_encryption_options"]
        assert opts["certificate"] == "/usr/lib/scylla/keys/internode-ccm_node.pem"
        assert opts["keyfile"] == "/usr/lib/scylla/keys/internode-ccm_node.key"

    def test_no_encryption_options_is_a_noop(self, monkeypatch, tmp_path):
        """update_yaml() must not blow up when no encryption is configured."""
        monkeypatch.setattr(ScyllaNode, "update_yaml", lambda self: None)
        monkeypatch.setattr(ScyllaPodmanNode, "read_scylla_yaml", lambda self: {})
        monkeypatch.setattr(ScyllaPodmanNode, "_get_rack_ip", lambda self: "127.0.0.1")

        node = self._make_node(tmp_path, self._make_cluster())
        node.update_yaml()

        assert not os.path.exists(os.path.join(node.get_path(), "keys"))


class TestPodmanImageImpliesScylla:
    def test_podman_image_without_scylla_is_accepted(self, tmp_path):
        import optparse
        from ccmlib.cmds.cluster_cmds import ClusterCreateCmd

        cmd = ClusterCreateCmd()
        parser = optparse.OptionParser()
        options, args = cmd.get_parser().parse_args(["--podman-image", "img", "--config-dir", str(tmp_path), "c1"])
        cmd.validate(parser, options, args)
        assert options.scylla is True
