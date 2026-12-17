import logging
from collections import OrderedDict

import pytest

from ccmlib import podman_host_checks as checks
from ccmlib.scylla_podman_cluster import PodmanNetworkTopology


def topo(spec):
    """{dc: {rack: n}} as the OrderedDicts populate() passes."""
    return OrderedDict((dc, OrderedDict(racks.items())) for dc, racks in spec.items())


def read_from(values):
    paths = {
        checks.AIO_MAX_NR: values.get("aio_max"),
        checks.AIO_NR: values.get("aio_used"),
        checks.GC_THRESH3: values.get("thresh3"),
    }
    return lambda path: paths[path]


def net(spec, inter_rack=1, inter_dc=50, loss=0.0):
    return PodmanNetworkTopology("c", topo(spec), inter_rack, inter_dc, loss)


class TestNeededTools:
    def test_single_rack_needs_nothing(self):
        assert checks.needed_tools(net({"dc1": {"r1": 5}})) == []

    def test_two_racks_one_dc_need_routes_and_inter_rack_delay(self):
        assert checks.needed_tools(net({"dc1": {"r1": 1, "r2": 1}})) == ["nsenter", "tc"]

    def test_two_racks_one_dc_without_inter_rack_delay_need_no_tc(self):
        # The inter-DC delay doesn't apply within one DC.
        assert checks.needed_tools(net({"dc1": {"r1": 1, "r2": 1}}, inter_rack=0)) == ["nsenter"]

    def test_two_dcs_without_any_shaping_need_only_routes(self):
        assert checks.needed_tools(net({"dc1": {"r1": 1}, "dc2": {"r1": 1}}, 0, 0)) == ["nsenter"]

    def test_two_dcs_with_loss_only_need_tc(self):
        assert checks.needed_tools(net({"dc1": {"r1": 1}, "dc2": {"r1": 1}}, 0, 0, 1.5)) == ["nsenter", "tc"]


class TestCheckHostTools:
    def test_raises_naming_missing_tools_and_package(self):
        with pytest.raises(RuntimeError, match=r"missing: tc\b.*iproute-tc"):
            checks.check_host_tools(
                net({"dc1": {"r1": 1}, "dc2": {"r1": 1}}),
                which=lambda tool: None if tool == "tc" else f"/usr/bin/{tool}",
            )

    def test_passes_when_nothing_is_needed(self):
        checks.check_host_tools(net({"dc1": {"r1": 3}}), which=lambda tool: None)


class TestLimits:
    def test_neighbour_entries_match_the_failed_99_node_cluster(self):
        # 3 DCs x 3 racks x 11 nodes overflowed the default gc_thresh3 of 1024.
        assert checks.required_neighbour_entries([11] * 9) == 1287

    def test_no_warnings_when_limits_suffice(self):
        read = read_from({"aio_max": 1048576, "aio_used": 0, "thresh3": 16384})
        assert checks.limit_warnings([11] * 9, total_shards=198, read_int=read) == []

    def test_warns_on_low_aio_max_nr_counting_aio_in_use(self):
        # 17 nodes x 2 shards need 68884 events, over the 65536 default.
        read = read_from({"aio_max": 65536, "aio_used": 0, "thresh3": 16384})
        warnings = checks.limit_warnings([17], total_shards=34, read_int=read)
        assert any("fs.aio-max-nr is 65536" in w and "need 68884" in w for w in warnings)
        assert checks.limit_warnings([16], total_shards=32, read_int=read) == []

        read = read_from({"aio_max": 1048576, "aio_used": 1048000, "thresh3": 16384})
        assert checks.limit_warnings([1], total_shards=2, read_int=read)

    def test_warns_on_low_gc_thresh3_with_suggestion(self):
        read = read_from({"aio_max": 1048576, "aio_used": 0, "thresh3": 1024})
        warnings = checks.limit_warnings([11] * 9, total_shards=198, read_int=read)
        assert any("gc_thresh3 is 1024" in w and "4096/8192/16384" in w for w in warnings)
        assert warnings[-1].startswith("See ")

    def test_unreadable_limits_are_skipped(self):
        assert checks.limit_warnings([100], total_shards=1000, read_int=lambda path: None) == []

    def test_warn_host_limits_logs(self, caplog):
        read = read_from({"aio_max": 65536, "aio_used": 0, "thresh3": 1024})
        with caplog.at_level(logging.WARNING, logger="ccm"):
            racks = {"r1": 11, "r2": 11, "r3": 11}
            checks.warn_host_limits(topo({"dc1": racks, "dc2": racks, "dc3": racks}), 198, read_int=read)
        assert "aio-max-nr" in caplog.text and "gc_thresh3" in caplog.text
