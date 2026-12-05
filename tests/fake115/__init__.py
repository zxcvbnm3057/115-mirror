"""Local fake of the 115 Open API + Aliyun OSS upload endpoints.

Public API::

    from fake115 import Fake115Config, Fake115Server

or, from the project root::

    from tests.fake115 import Fake115Config, Fake115Server
"""

from __future__ import annotations

from .oss import (
    RangeNotSatisfiable,
    canonicalized_oss_headers,
    canonicalized_resource,
    md5_etag,
    parse_complete_multipart,
    parse_range,
    sha1_upper,
    sign_v1,
    verify_oss_signature,
)
from .server import Fake115Config, Fake115Server

__all__ = [
    "Fake115Config",
    "Fake115Server",
    "RangeNotSatisfiable",
    "canonicalized_oss_headers",
    "canonicalized_resource",
    "md5_etag",
    "parse_complete_multipart",
    "parse_range",
    "sha1_upper",
    "sign_v1",
    "verify_oss_signature",
]
