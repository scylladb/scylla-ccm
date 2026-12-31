"""
Helpers for finding which ScyllaDB releases are current, based on the same
sources used by scylla-cluster-tests (SCT):

* the list of supported versions published in the ScyllaDB docs
* `latest.yaml` in the downloads bucket, which scylla-pkg updates on every GA promotion
"""
import argparse
import re
from functools import lru_cache

from ccmlib.utils.net import http_get
from packaging.version import Version
from ruamel.yaml import YAML

SUPPORTED_VERSIONS_URL = (
    "https://raw.githubusercontent.com/scylladb/scylladb-docs-homepage/main/docs/_static/data/supported_versions.json"
)
LATEST_RELEASE_URL = "https://s3.amazonaws.com/downloads.scylladb.com/downloads/scylla/latest.yaml"


@lru_cache(maxsize=None)
def get_supported_scylla_versions(url: str = SUPPORTED_VERSIONS_URL) -> tuple[str, ...]:
    """
    Return the major versions marked as "Supported" in the ScyllaDB docs, newest first.

    e.g. ("2026.3", "2026.2", "2026.1", "2025.1")
    """
    response = http_get(url, timeout=30)
    response.raise_for_status()

    supported = set()
    for entry in response.json().get("data", []):
        if entry.get("status", "").strip() != "Supported":
            continue
        # entries look like "ScyllaDB 2026.1" or "ScyllaDB 2025.1 (LTS)"
        if match := re.search(r"(\d{4}\.\d+)", entry.get("version", "")):
            supported.add(match.group(1))

    if not supported:
        raise ValueError(f"no supported ScyllaDB versions found in {url}")
    return tuple(sorted(supported, key=Version, reverse=True))


@lru_cache(maxsize=None)
def get_latest_scylla_release(url: str = LATEST_RELEASE_URL) -> str:
    """
    Return the latest GA ScyllaDB release: `latest` in the downloads bucket's latest.yaml.

    e.g. "2026.3.1"
    """
    response = http_get(url, timeout=30)
    response.raise_for_status()
    content = YAML(typ="safe").load(response.text)
    latest = content.get("latest") if isinstance(content, dict) else None
    if not (isinstance(latest, str) and re.fullmatch(r"\d+\.\d+\.\d+", latest)):
        raise ValueError(f"{url} has no GA version in 'latest': {latest!r}")
    return latest


def main():
    parser = argparse.ArgumentParser(description="Print current ScyllaDB release versions")
    parser.add_argument("what", choices=["latest", "supported"],
                        help="'latest' - the latest release (e.g. 2026.3.1), "
                             "'supported' - all supported major versions (e.g. 2026.3 2026.1)")
    args = parser.parse_args()

    if args.what == "latest":
        print(get_latest_scylla_release())
    else:
        print(" ".join(get_supported_scylla_versions()))


if __name__ == "__main__":
    main()
