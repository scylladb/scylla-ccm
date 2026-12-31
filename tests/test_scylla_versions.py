from unittest.mock import MagicMock, patch

import pytest

from ccmlib.utils.scylla_versions import get_supported_scylla_versions, get_latest_scylla_release

SUPPORTED_VERSIONS_JSON = {
    "data": [
        {"version": "ScyllaDB 2026.2", "status": "Supported"},
        {"version": "ScyllaDB 2026.3", "status": "Supported"},
        {"version": "ScyllaDB 2026.1 (LTS)", "status": "Supported"},
        {"version": "ScyllaDB 2025.4", "status": "Not supported"},
        {"version": "ScyllaDB 2025.3", "status": " Not supported"},
        {"version": "ScyllaDB 2025.1 (LTS)", "status": "Supported "},
        {"version": "Enterprise 2024.2", "status": "Not supported"},
        {"version": "Open Source 6.2", "status": "Not supported"},
    ]
}


def mock_response(json_data=None, text=""):
    response = MagicMock()
    response.raise_for_status.return_value = None
    response.json.return_value = json_data
    response.text = text
    return patch("ccmlib.utils.scylla_versions.http_get", return_value=response)


@pytest.fixture(autouse=True)
def clear_caches():
    get_supported_scylla_versions.cache_clear()
    get_latest_scylla_release.cache_clear()
    yield
    get_supported_scylla_versions.cache_clear()
    get_latest_scylla_release.cache_clear()


def test_get_supported_scylla_versions():
    with mock_response(SUPPORTED_VERSIONS_JSON):
        assert get_supported_scylla_versions() == ("2026.3", "2026.2", "2026.1", "2025.1")


def test_get_supported_scylla_versions_none_supported():
    with mock_response({"data": [{"version": "Enterprise 2024.2", "status": "Not supported"}]}):
        with pytest.raises(ValueError, match="no supported ScyllaDB versions"):
            get_supported_scylla_versions()


def test_get_latest_scylla_release():
    with mock_response(text="# Updated by scylla-pkg\nlatest: 2026.4.2\nseries:\n  '2026.4': 2026.4.2\n"):
        assert get_latest_scylla_release() == "2026.4.2"


@pytest.mark.parametrize("text", [
    pytest.param("", id="empty"),
    pytest.param("- 2026.4.0\n", id="not_a_mapping"),
    pytest.param("series:\n  '2026.4': 2026.4.0\n", id="no_latest"),
    pytest.param("latest: 2026.4.0~rc1\n", id="rc"),
    pytest.param("latest: 2026.4\n", id="series_only"),
])
def test_get_latest_scylla_release_without_ga(text):
    with mock_response(text=text):
        with pytest.raises(ValueError, match="has no GA version in 'latest'"):
            get_latest_scylla_release()
