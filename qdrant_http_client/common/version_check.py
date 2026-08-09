import logging
from collections import namedtuple
from typing import Any

import httpx

from qdrant_http_client.auth import BearerAuth

Version = namedtuple("Version", ["major", "minor", "rest"])
logger = logging.getLogger(__name__)

# Keep this synchronized with the OpenAPI-generated models.
SUPPORTED_QDRANT_VERSION = "1.18.2"


def get_server_version(
    rest_uri: str,
    rest_headers: dict[str, Any],
    auth_provider: BearerAuth | None,
    timeout: int,
) -> str | None:
    response = httpx.get(
        rest_uri, headers=rest_headers, auth=auth_provider, timeout=timeout
    )

    if response.status_code == 200:
        version_info = response.json().get("version", None)
        if not version_info:
            logger.debug(
                "Unable to parse response from server: %s; server version "
                "defaults to None",
                response,
            )
        return version_info
    else:
        logger.debug(
            "Unexpected response from server: %s; server version defaults to None",
            response,
        )
    return None


def parse_version(version: str) -> Version:
    if not version:
        raise ValueError("Version is None")
    try:
        major, minor, *rest = version.split(".")
        return Version(int(major), int(minor), rest)
    except ValueError as er:
        raise ValueError(
            f"Unable to parse version, expected format: x.y.z, found: {version}"
        ) from er


def is_compatible(client_version: str | None, server_version: str | None) -> bool:
    if not client_version:
        logger.debug("Unable to compare with client version %s", client_version)
        return False

    if not server_version:
        logger.debug("Unable to compare with server version %s", server_version)
        return False

    if client_version == server_version:
        return True

    try:
        parsed_server_version = parse_version(server_version)
        parsed_client_version = parse_version(client_version)
    except ValueError as er:
        logger.debug("Unable to compare versions: %s", er)
        return False

    major_dif = abs(parsed_server_version.major - parsed_client_version.major)
    if major_dif >= 1:
        return False
    return abs(parsed_server_version.minor - parsed_client_version.minor) <= 1
