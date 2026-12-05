"""Self-tests for the local fake 115 + OSS server.

Run with::

    python -m pytest tests/unit/test_fake115_server.py -q
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import http.client
import json
import sys
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from email.utils import formatdate
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
# Make ``import fake115`` work regardless of pytest's import mode / cwd.
sys.path.insert(0, str(ROOT / "tests"))

from fake115 import Fake115Config, Fake115Server  # noqa: E402


# ---------------------------------------------------------------------------
# Tiny stdlib HTTP client
# ---------------------------------------------------------------------------
@dataclass
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes

    def json(self) -> dict:
        return json.loads(self.body.decode("utf-8"))

    def xml_root(self) -> ET.Element:
        return ET.fromstring(self.body)


def _encode_multipart(fields: dict[str, str]) -> tuple[bytes, str]:
    boundary = "----fake115" + uuid.uuid4().hex
    chunks: list[bytes] = []
    for name, value in fields.items():
        chunks.append(f"--{boundary}\r\n".encode())
        chunks.append(
            f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
        )
        chunks.append(str(value).encode("utf-8"))
        chunks.append(b"\r\n")
    chunks.append(f"--{boundary}--\r\n".encode())
    return b"".join(chunks), f"multipart/form-data; boundary={boundary}"


def request(
    base_url: str,
    method: str,
    path: str,
    *,
    form: dict[str, str] | None = None,
    urlencoded: bool = False,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> HttpResponse:
    split = urllib.parse.urlsplit(base_url)
    connection = http.client.HTTPConnection(split.hostname, split.port, timeout=10)
    merged = dict(headers or {})
    data = body
    if form is not None:
        if urlencoded:
            data = urllib.parse.urlencode(form).encode("utf-8")
            merged.setdefault(
                "Content-Type", "application/x-www-form-urlencoded"
            )
        else:
            data, content_type = _encode_multipart(form)
            merged.setdefault("Content-Type", content_type)
    try:
        connection.request(method, path, data, merged)
        response = connection.getresponse()
        payload = response.read()
        return HttpResponse(
            response.status,
            {name.lower(): value for name, value in response.getheaders()},
            payload,
        )
    finally:
        connection.close()


def _sha1_upper(data: bytes) -> str:
    return hashlib.sha1(data).hexdigest().upper()


def _bearer(server: Fake115Server) -> dict[str, str]:
    access, _ = server.current_tokens()
    return {"Authorization": f"Bearer {access}"}


# ---------------------------------------------------------------------------
# Minimal OSS SigV1 client used to exercise the upload backend
# ---------------------------------------------------------------------------
class OssClient:
    def __init__(self, server: Fake115Server) -> None:
        self.server = server
        response = request(
            server.base_url,
            "GET",
            "/open/upload/get_token",
            headers=_bearer(server),
        )
        assert response.status == 200
        data = response.json()["data"]
        self.access_key = data["AccessKeyId"]
        self.secret = data["AccessKeySecret"]
        self.security_token = data["SecurityToken"]

    def signed_headers(
        self,
        method: str,
        bucket: str,
        key: str,
        *,
        content_type: str = "",
        content_md5: str = "",
        extra: dict[str, str] | None = None,
        subresources: dict[str, str] | None = None,
    ) -> dict[str, str]:
        date = formatdate(usegmt=True)
        headers: dict[str, str] = {
            "Date": date,
            "x-oss-security-token": self.security_token,
        }
        if content_type:
            headers["Content-Type"] = content_type
        if content_md5:
            headers["Content-MD5"] = content_md5
        headers.update(extra or {})

        canonical_headers = "".join(
            f"{name}:{value.strip()}\n"
            for name, value in sorted(
                (name.lower(), value)
                for name, value in headers.items()
                if name.lower().startswith("x-oss-")
            )
        )
        resource = f"/{bucket}/{key}"
        if subresources:
            pieces = []
            for name in ("partNumber", "uploadId", "uploads"):
                if name not in subresources:
                    continue
                value = subresources[name]
                pieces.append(f"{name}={value}" if value else name)
            if pieces:
                resource += "?" + "&".join(pieces)
        string_to_sign = (
            f"{method}\n{content_md5}\n{content_type}\n{date}\n"
            f"{canonical_headers}{resource}"
        )
        signature = base64.b64encode(
            hmac.new(
                self.secret.encode("utf-8"),
                string_to_sign.encode("utf-8"),
                hashlib.sha1,
            ).digest()
        ).decode("ascii")
        headers["Authorization"] = f"OSS {self.access_key}:{signature}"
        return headers

    def put_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        callback: bool = True,
    ) -> HttpResponse:
        extra: dict[str, str] = {}
        if callback:
            extra["x-oss-callback"] = base64.b64encode(b"{}").decode("ascii")
            extra["x-oss-callback-var"] = base64.b64encode(
                b'{"x:var":"1"}'
            ).decode("ascii")
        headers = self.signed_headers(
            "PUT",
            bucket,
            key,
            content_type=content_type,
            extra=extra,
        )
        return request(
            self.server.base_url,
            "PUT",
            f"/{bucket}/{key}",
            body=data,
            headers=headers,
        )


def _complete_xml(parts: list[tuple[int, str]]) -> bytes:
    body = "".join(
        f"<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag></Part>"
        for number, etag in parts
    )
    return f"<CompleteMultipartUpload>{body}</CompleteMultipartUpload>".encode()


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------
@pytest.fixture()
def make_server():
    servers: list[Fake115Server] = []

    def _make(**kwargs) -> Fake115Server:
        server = Fake115Server(Fake115Config(**kwargs))
        server.start()
        servers.append(server)
        return server

    yield _make
    for server in servers:
        server.stop()


@pytest.fixture()
def server(make_server) -> Fake115Server:
    return make_server()


# ---------------------------------------------------------------------------
# OAuth
# ---------------------------------------------------------------------------
def test_oauth_code_exchange_refresh_rotation_and_errors(server: Fake115Server):
    base = server.base_url
    state = "state-42"

    # response_type validation
    bad = request(
        base,
        "GET",
        "/open/authorize?"
        + urllib.parse.urlencode(
            {
                "client_id": "test-app",
                "redirect_uri": "http://localhost/callback",
                "response_type": "token",
                "state": state,
            }
        ),
    )
    assert bad.status == 200
    assert bad.json()["state"] == 0
    assert bad.json()["code"] == 40140127

    # success -> 302 with code + state
    good = request(
        base,
        "GET",
        "/open/authorize?"
        + urllib.parse.urlencode(
            {
                "client_id": "test-app",
                "redirect_uri": "http://localhost/callback",
                "response_type": "code",
                "state": state,
            }
        ),
    )
    assert good.status == 302
    location = good.headers["location"]
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(location).query)
    assert query["state"] == [state]
    code = query["code"][0]

    token_form = {
        "client_id": "test-app",
        "client_secret": "test-secret",
        "code": code,
        "redirect_uri": "http://localhost/callback",
        "grant_type": "authorization_code",
    }
    exchanged = request(
        base, "POST", "/open/authCodeToToken", form=token_form, urlencoded=True
    )
    payload = exchanged.json()
    assert payload["state"] == 1
    assert payload["code"] == 0
    assert payload["data"]["expires_in"] == 7200
    access2 = payload["data"]["access_token"]
    refresh2 = payload["data"]["refresh_token"]
    assert (access2, refresh2) == server.current_tokens()
    assert access2 != server.config.access_token

    # the access token works against business endpoints
    info = request(base, "GET", "/open/user/info", headers=_bearer(server))
    assert info.json()["state"] is True

    # authorization code is single use
    reused = request(
        base, "POST", "/open/authCodeToToken", form=token_form, urlencoded=True
    )
    assert reused.json()["code"] == 40140134

    # refresh rotates both tokens
    rotated = request(
        base,
        "POST",
        "/open/refreshToken",
        form={"refresh_token": refresh2},
        urlencoded=True,
    )
    rotated_payload = rotated.json()
    assert rotated_payload["state"] == 1
    access3 = rotated_payload["data"]["access_token"]
    refresh3 = rotated_payload["data"]["refresh_token"]
    assert access3 != access2
    assert refresh3 != refresh2
    assert (access3, refresh3) == server.current_tokens()

    # superseded access token -> 40140126
    old_access = request(
        base,
        "GET",
        "/open/user/info",
        headers={"Authorization": f"Bearer {access2}"},
    )
    assert old_access.json()["code"] == 40140126
    # superseded refresh token -> 40140120
    old_refresh = request(
        base,
        "POST",
        "/open/refreshToken",
        form={"refresh_token": refresh2},
        urlencoded=True,
    )
    assert old_refresh.json()["code"] == 40140120

    # expiring the current access token -> 40140125
    server.expire_access_token()
    expired = request(
        base,
        "GET",
        "/open/user/info",
        headers={"Authorization": f"Bearer {access3}"},
    )
    expired_payload = expired.json()
    assert expired_payload["code"] == 40140125
    assert expired_payload["message"] == "access_token expired"

    # refresh still works with an expired access token
    refreshed = request(
        base,
        "POST",
        "/open/refreshToken",
        form={"refresh_token": refresh3},
        urlencoded=True,
    )
    assert refreshed.json()["state"] == 1
    access4 = refreshed.json()["data"]["access_token"]
    refresh4 = refreshed.json()["data"]["refresh_token"]

    # terminal refresh-token errors -> eventually 40140137
    server.invalidate_refresh_token(40140119)
    terminal1 = request(
        base,
        "POST",
        "/open/refreshToken",
        form={"refresh_token": refresh4},
        urlencoded=True,
    )
    assert terminal1.json()["code"] == 40140119
    terminal2 = request(
        base,
        "POST",
        "/open/refreshToken",
        form={"refresh_token": refresh4},
        urlencoded=True,
    )
    assert terminal2.json()["code"] == 40140137

    # unknown access token
    unknown = request(
        base,
        "GET",
        "/open/user/info",
        headers={"Authorization": "Bearer not-a-real-token"},
    )
    assert unknown.json()["code"] == 40140125

    # request recording includes parsed form fields
    recorded = server.requests()
    assert any(
        item["path"] == "/open/authCodeToToken"
        and item["form"].get("code") == code
        and item["method"] == "POST"
        for item in recorded
    )
    assert access4  # keep the variable meaningful


# ---------------------------------------------------------------------------
# User info + drive CRUD
# ---------------------------------------------------------------------------
def test_user_info_and_drive_crud(server: Fake115Server):
    base = server.base_url
    auth = _bearer(server)
    file_id = server.add_file("hello.txt", b"hello world")
    folder_id = server.add_folder("docs")
    nested_id = server.add_file("a.txt", b"abcdef", parent_id=folder_id)
    nested_sha1 = _sha1_upper(b"abcdef")

    info = request(base, "GET", "/open/user/info", headers=auth).json()
    assert info["state"] is True
    assert info["data"]["user_id"] == 10001
    assert info["data"]["user_name"] == "tester"
    assert info["data"]["vip_info"]["level_name"] == "原石会员"
    assert info["data"]["rt_space_info"]["all_use"]["size"] == 17

    listing = request(
        base,
        "GET",
        "/open/ufile/files?"
        + urllib.parse.urlencode({"cid": "0", "limit": "10", "show_dir": "1"}),
        headers=auth,
    ).json()
    assert listing["state"] is True
    assert listing["count"] == 2
    assert {item["fn"] for item in listing["data"]} == {"hello.txt", "docs"}
    hello = next(item for item in listing["data"] if item["fid"] == file_id)
    assert hello["fc"] == "1"
    assert hello["sha1"] == _sha1_upper(b"hello world")
    assert hello["fs"] == 11
    assert hello["aid"] == "1"

    folder_listing = request(
        base,
        "GET",
        "/open/ufile/files?"
        + urllib.parse.urlencode({"cid": folder_id, "limit": "10"}),
        headers=auth,
    ).json()
    assert [item["fn"] for item in folder_listing["data"]] == ["a.txt"]

    details = request(
        base,
        "GET",
        f"/open/folder/get_info?file_id={nested_id}",
        headers=auth,
    ).json()
    assert details["state"] is True
    assert details["data"]["file_id"] == nested_id
    assert details["data"]["sha1"] == nested_sha1
    assert details["data"]["file_category"] == "1"
    assert details["data"]["size_byte"] == 6
    # ``paths[-1]`` is the immediate parent (clients derive parent_id from it).
    assert details["data"]["paths"][-1]["file_id"] == folder_id

    by_path = request(
        base,
        "POST",
        "/open/folder/get_info",
        form={"path": "/docs/a.txt"},
        headers=auth,
    ).json()
    assert by_path["state"] is True
    assert by_path["data"]["file_id"] == nested_id

    updated = request(
        base,
        "POST",
        "/open/ufile/update",
        form={"file_id": nested_id, "file_name": "renamed.txt", "star": "1"},
        headers=auth,
    ).json()
    assert updated["state"] is True
    assert updated["data"] == {"file_name": "renamed.txt", "star": 1}

    search = request(
        base,
        "GET",
        "/open/ufile/search?"
        + urllib.parse.urlencode({"search_value": "renamed", "limit": "10"}),
        headers=auth,
    ).json()
    assert search["count"] == 1
    assert search["data"][0]["file_name"] == "renamed.txt"
    assert search["data"][0]["file_category"] == "1"

    moved = request(
        base,
        "POST",
        "/open/ufile/move",
        form={"file_ids": nested_id, "to_cid": "0"},
        headers=auth,
    ).json()
    assert moved["state"] is True
    assert server.get_node(nested_id)["parent_id"] == "0"

    # put it back so the recursive folder copy below has content
    moved_back = request(
        base,
        "POST",
        "/open/ufile/move",
        form={"file_ids": nested_id, "to_cid": folder_id},
        headers=auth,
    ).json()
    assert moved_back["state"] is True

    copied = request(
        base,
        "POST",
        "/open/ufile/copy",
        form={"pid": "0", "file_id": folder_id, "nodupli": "0"},
        headers=auth,
    ).json()
    assert copied["state"] is True
    root_children = server.list_children("0")
    assert sum(1 for node in root_children if node["file_name"] == "docs") == 2
    copied_folder = next(
        node
        for node in root_children
        if node["file_name"] == "docs" and node["file_id"] != folder_id
    )
    copied_children = server.list_children(copied_folder["file_id"])
    assert [node["file_name"] for node in copied_children] == ["renamed.txt"]

    deleted = request(
        base,
        "POST",
        "/open/ufile/delete",
        form={"file_ids": file_id, "parent_id": "0"},
        headers=auth,
    ).json()
    assert deleted["state"] is True
    assert deleted["data"] == []
    assert server.get_node(file_id) is None
    gone = request(
        base,
        "GET",
        f"/open/folder/get_info?file_id={file_id}",
        headers=auth,
    ).json()
    assert gone["state"] is False
    assert gone["code"] == 20004
    assert gone["message"] == "文件不存在"
    assert all(item["file_id"] != file_id for item in server.list_children("0"))


def test_deletion_modes(make_server):
    manual = make_server(deletion_mode="manual")
    base = manual.base_url
    auth = _bearer(manual)
    file_id = manual.add_file("manual.txt", b"x")
    request(
        manual.base_url,
        "POST",
        "/open/ufile/delete",
        form={"file_ids": file_id},
        headers=auth,
    )
    # pending until explicitly applied
    still_there = request(
        base, "GET", f"/open/folder/get_info?file_id={file_id}", headers=auth
    ).json()
    assert still_there["state"] is True
    manual.apply_pending_deletions()
    gone = request(
        base, "GET", f"/open/folder/get_info?file_id={file_id}", headers=auth
    ).json()
    assert gone["code"] == 20004
    assert manual.get_node(file_id) is None

    delayed = make_server(
        deletion_mode="delayed", deletion_delay_seconds=0.15
    )
    delayed_auth = _bearer(delayed)
    delayed_id = delayed.add_file("delayed.txt", b"y")
    request(
        delayed.base_url,
        "POST",
        "/open/ufile/delete",
        form={"file_ids": delayed_id},
        headers=delayed_auth,
    )
    # still visible during the delay window
    visible = request(
        delayed.base_url,
        "GET",
        f"/open/folder/get_info?file_id={delayed_id}",
        headers=delayed_auth,
    ).json()
    assert visible["state"] is True
    time.sleep(0.2)
    after_delay = request(
        delayed.base_url,
        "GET",
        f"/open/folder/get_info?file_id={delayed_id}",
        headers=delayed_auth,
    ).json()
    assert after_delay["code"] == 20004


# ---------------------------------------------------------------------------
# Download URLs / Range
# ---------------------------------------------------------------------------
def test_downurl_and_range_download(server: Fake115Server):
    base = server.base_url
    auth = _bearer(server)
    payload = bytes(range(256))
    file_id = server.add_file("range.bin", payload)
    node = server.get_node(file_id)
    assert node is not None

    downurl = request(
        base,
        "POST",
        "/open/ufile/downurl",
        form={"pick_code": node["pick_code"]},
        headers=auth,
    ).json()
    assert downurl["state"] is True
    entry = downurl["data"][file_id]
    assert entry["file_size"] == 256
    assert entry["sha1"] == _sha1_upper(payload)
    url = entry["url"]["url"]
    split = urllib.parse.urlsplit(url)
    assert split.netloc == urllib.parse.urlsplit(base).netloc
    download_path = split.path + "?" + split.query

    full = request(base, "GET", download_path)
    assert full.status == 200
    assert full.body == payload
    assert full.headers["accept-ranges"] == "bytes"

    partial = request(
        base, "GET", download_path, headers={"Range": "bytes=10-19"}
    )
    assert partial.status == 206
    assert partial.body == payload[10:20]
    assert partial.headers["content-range"] == "bytes 10-19/256"

    tail = request(base, "GET", download_path, headers={"Range": "bytes=250-"})
    assert tail.status == 206
    assert tail.body == payload[250:]

    unsatisfiable = request(
        base, "GET", download_path, headers={"Range": "bytes=999-"}
    )
    assert unsatisfiable.status == 416
    assert unsatisfiable.headers["content-range"] == "bytes */256"

    bad_token = request(
        base,
        "GET",
        split.path + "?token=deadbeef&expires=" + split.query.split("expires=")[1],
    )
    assert bad_token.status == 403


# ---------------------------------------------------------------------------
# Simple (PutObject) upload
# ---------------------------------------------------------------------------
def test_upload_init_get_token_and_put_object(server: Fake115Server):
    base = server.base_url
    auth = _bearer(server)
    folder_id = server.add_folder("uploads")
    payload = b"hello oss upload" * 1000
    sha1 = _sha1_upper(payload)
    target = f"U_1_{folder_id}"

    init = request(
        base,
        "POST",
        "/open/upload/init",
        form={
            "file_name": "up.bin",
            "file_size": str(len(payload)),
            "target": target,
            "fileid": sha1,
            "upload_v2": "1",
        },
        headers=auth,
    ).json()
    assert init["state"] is True
    data = init["data"]
    assert data["status"] == 1
    assert data["code"] == 0
    assert data["target"] == target
    assert data["bucket"] == "fhnfile"
    # endpoint is the fake origin, never origin + bucket
    assert data["endpoint"] == base
    assert data["callback"]["callback"] == "cb-token"
    assert data["callback"]["callback_var"] == "cb-var"
    pick_code = data["pick_code"]
    bucket = data["bucket"]
    object_key = data["object"]
    assert pick_code in server.upload_sessions()

    resumed = request(
        base,
        "POST",
        "/open/upload/resume",
        form={
            "file_size": str(len(payload)),
            "target": target,
            "fileid": sha1,
            "pick_code": pick_code,
        },
        headers=auth,
    ).json()
    assert resumed["state"] is True
    assert resumed["data"]["object"] == object_key
    assert resumed["data"]["endpoint"] == base
    assert resumed["data"]["pick_code"] == pick_code

    token = request(
        base, "GET", "/open/upload/get_token", headers=auth
    ).json()
    assert token["state"] is True
    token_data = token["data"]
    assert token_data["endpoint"] == base
    assert token_data["AccessKeySecret"]
    assert token_data["SecurityToken"]
    assert token_data["AccessKeyId"]
    assert token_data["Expiration"]
    assert token_data["transfer_config"] == {
        "rate": 0,
        "unit": "bytes_per_second",
    }

    oss = OssClient(server)
    put = oss.put_object(bucket, object_key, payload)
    assert put.status == 200
    assert put.headers["etag"] == '"' + hashlib.md5(payload).hexdigest() + '"'

    listing = request(
        base,
        "GET",
        "/open/ufile/files?"
        + urllib.parse.urlencode({"cid": folder_id, "show_dir": "1"}),
        headers=auth,
    ).json()
    assert listing["count"] == 1
    uploaded = listing["data"][0]
    assert uploaded["fn"] == "up.bin"
    assert uploaded["fs"] == len(payload)
    assert uploaded["sha1"] == sha1

    details = request(
        base,
        "GET",
        f"/open/folder/get_info?file_id={uploaded['fid']}",
        headers=auth,
    ).json()
    assert details["state"] is True
    assert details["data"]["sha1"] == sha1
    assert details["data"]["size_byte"] == len(payload)


# ---------------------------------------------------------------------------
# Multipart upload
# ---------------------------------------------------------------------------
def test_multipart_upload(server: Fake115Server):
    base = server.base_url
    auth = _bearer(server)
    folder_id = server.add_folder("multi")
    payload = b"AAA" * 200 + b"BBBB" * 100
    sha1 = _sha1_upper(payload)
    target = f"U_1_{folder_id}"

    init = request(
        base,
        "POST",
        "/open/upload/init",
        form={
            "file_name": "multi.bin",
            "file_size": str(len(payload)),
            "target": target,
            "fileid": sha1,
        },
        headers=auth,
    ).json()
    data = init["data"]
    bucket, object_key = data["bucket"], data["object"]
    oss = OssClient(server)

    initiated = request(
        base,
        "POST",
        f"/{bucket}/{object_key}?uploads",
        headers=oss.signed_headers(
            "POST", bucket, object_key, subresources={"uploads": ""}
        ),
    )
    assert initiated.status == 200
    upload_id = initiated.xml_root().findtext("UploadId")
    assert upload_id

    split = len(payload) // 2
    parts = {1: payload[:split], 2: payload[split:]}
    etags: dict[int, str] = {}
    for number, chunk in parts.items():
        uploaded = request(
            base,
            "PUT",
            f"/{bucket}/{object_key}?partNumber={number}&uploadId={upload_id}",
            body=chunk,
            headers=oss.signed_headers(
                "PUT",
                bucket,
                object_key,
                subresources={
                    "partNumber": str(number),
                    "uploadId": upload_id,
                },
            ),
        )
        assert uploaded.status == 200
        etags[number] = uploaded.headers["etag"]
        assert etags[number] == '"' + hashlib.md5(chunk).hexdigest() + '"'

    listed = request(
        base,
        "GET",
        f"/{bucket}/{object_key}?uploadId={upload_id}",
        headers=oss.signed_headers(
            "GET",
            bucket,
            object_key,
            subresources={"uploadId": upload_id},
        ),
    )
    assert listed.status == 200
    listed_root = listed.xml_root()
    assert listed_root.tag == "ListPartsResult"
    listed_parts = listed_root.findall("Part")
    assert [int(part.findtext("PartNumber")) for part in listed_parts] == [1, 2]
    assert [int(part.findtext("Size")) for part in listed_parts] == [
        len(parts[1]),
        len(parts[2]),
    ]
    assert listed_root.findtext("IsTruncated") == "false"

    completed = request(
        base,
        "POST",
        f"/{bucket}/{object_key}?uploadId={upload_id}",
        body=_complete_xml([(1, etags[1]), (2, etags[2])]),
        headers=oss.signed_headers(
            "POST",
            bucket,
            object_key,
            content_type="application/xml",
            subresources={"uploadId": upload_id},
        ),
    )
    assert completed.status == 200
    assert completed.xml_root().tag == "CompleteMultipartUploadResult"

    listing = request(
        base,
        "GET",
        "/open/ufile/files?"
        + urllib.parse.urlencode({"cid": folder_id, "show_dir": "1"}),
        headers=auth,
    ).json()
    assert listing["count"] == 1
    uploaded_node = listing["data"][0]
    assert uploaded_node["fn"] == "multi.bin"
    assert uploaded_node["fs"] == len(payload)
    assert uploaded_node["sha1"] == sha1

    session_info = server.upload_sessions()[data["pick_code"]]
    assert session_info["status"] == "completed"
    assert session_info["file_id"] == uploaded_node["fid"]


# ---------------------------------------------------------------------------
# Sign challenge / instant upload
# ---------------------------------------------------------------------------
def test_sign_challenge_reject_and_instant_upload(make_server):
    payload = bytes(range(256)) * 10
    sha1 = _sha1_upper(payload)
    server = make_server(
        enable_sign_challenge=True, default_instant_upload=True
    )
    server.seed_blob(sha1, payload)
    folder_id = server.add_folder("signed")
    target = f"U_1_{folder_id}"
    base = server.base_url
    auth = _bearer(server)
    form = {
        "file_name": "signed.bin",
        "file_size": str(len(payload)),
        "target": target,
        "fileid": sha1,
    }

    challenge = request(
        base, "POST", "/open/upload/init", form=form, headers=auth
    ).json()
    assert challenge["state"] is True
    assert challenge["code"] == 701
    assert challenge["data"]["status"] == 7
    assert challenge["data"]["sign_check"] == "0-99"
    sign_key = challenge["data"]["sign_key"]

    rejected = request(
        base,
        "POST",
        "/open/upload/init",
        form={**form, "sign_key": sign_key, "sign_val": "0" * 40},
        headers=auth,
    ).json()
    assert rejected["code"] == 702
    assert rejected["data"]["status"] == 8
    assert rejected["data"]["sign_key"]

    start, end = (int(value) for value in rejected["data"]["sign_check"].split("-"))
    sign_val = _sha1_upper(payload[start : end + 1])

    server.reject_next_sign(True)
    forced = request(
        base,
        "POST",
        "/open/upload/init",
        form={
            **form,
            "sign_key": rejected["data"]["sign_key"],
            "sign_val": sign_val,
        },
        headers=auth,
    ).json()
    assert forced["code"] == 700
    assert forced["data"]["status"] == 6

    start, end = (int(value) for value in forced["data"]["sign_check"].split("-"))
    sign_val = _sha1_upper(payload[start : end + 1])
    instant = request(
        base,
        "POST",
        "/open/upload/init",
        form={
            **form,
            "sign_key": forced["data"]["sign_key"],
            "sign_val": sign_val,
        },
        headers=auth,
    ).json()
    assert instant["state"] is True
    assert instant["code"] == 0
    assert instant["data"]["status"] == 2
    file_id = instant["data"]["file_id"]
    node = server.get_node(file_id)
    assert node is not None
    assert node["sha1"] == sha1
    assert node["size"] == len(payload)
    assert node["file_name"] == "signed.bin"


# ---------------------------------------------------------------------------
# Fault injection
# ---------------------------------------------------------------------------
def test_upload_part_failure_dropped_complete_and_request_faults(
    server: Fake115Server,
):
    base = server.base_url
    auth = _bearer(server)
    folder_id = server.add_folder("faults")
    oss = OssClient(server)

    def start_multipart(name: str, payload: bytes) -> tuple[str, str, str, str]:
        init = request(
            base,
            "POST",
            "/open/upload/init",
            form={
                "file_name": name,
                "file_size": str(len(payload)),
                "target": f"U_1_{folder_id}",
                "fileid": _sha1_upper(payload),
            },
            headers=auth,
        ).json()
        bucket, object_key = init["data"]["bucket"], init["data"]["object"]
        initiated = request(
            base,
            "POST",
            f"/{bucket}/{object_key}?uploads",
            headers=oss.signed_headers(
                "POST", bucket, object_key, subresources={"uploads": ""}
            ),
        )
        upload_id = initiated.xml_root().findtext("UploadId")
        return bucket, object_key, upload_id, init["data"]["pick_code"]

    # 1) injected part 500 then successful retry
    payload = b"fault-part" * 500
    bucket, object_key, upload_id, _ = start_multipart("retry.bin", payload)
    server.fail_next_upload_parts(1)
    failed_part = request(
        base,
        "PUT",
        f"/{bucket}/{object_key}?partNumber=1&uploadId={upload_id}",
        body=payload,
        headers=oss.signed_headers(
            "PUT",
            bucket,
            object_key,
            subresources={"partNumber": "1", "uploadId": upload_id},
        ),
    )
    assert failed_part.status == 500
    retried = request(
        base,
        "PUT",
        f"/{bucket}/{object_key}?partNumber=1&uploadId={upload_id}",
        body=payload,
        headers=oss.signed_headers(
            "PUT",
            bucket,
            object_key,
            subresources={"partNumber": "1", "uploadId": upload_id},
        ),
    )
    assert retried.status == 200
    finished = request(
        base,
        "POST",
        f"/{bucket}/{object_key}?uploadId={upload_id}",
        body=_complete_xml([(1, retried.headers["etag"])]),
        headers=oss.signed_headers(
            "POST",
            bucket,
            object_key,
            content_type="application/xml",
            subresources={"uploadId": upload_id},
        ),
    )
    assert finished.status == 200

    # 2) dropped CompleteMultipartUpload response: state is committed first
    payload2 = b"lost-response" * 400
    bucket2, object2, upload2, _ = start_multipart("lost.bin", payload2)
    part = request(
        base,
        "PUT",
        f"/{bucket2}/{object2}?partNumber=1&uploadId={upload2}",
        body=payload2,
        headers=oss.signed_headers(
            "PUT",
            bucket2,
            object2,
            subresources={"partNumber": "1", "uploadId": upload2},
        ),
    )
    server.drop_next_complete_response(True)
    with pytest.raises(
        (http.client.RemoteDisconnected, ConnectionResetError, http.client.BadStatusLine)
    ):
        request(
            base,
            "POST",
            f"/{bucket2}/{object2}?uploadId={upload2}",
            body=_complete_xml([(1, part.headers["etag"])]),
            headers=oss.signed_headers(
                "POST",
                bucket2,
                object2,
                content_type="application/xml",
                subresources={"uploadId": upload2},
            ),
        )
    children = server.list_children(folder_id)
    lost_node = next(node for node in children if node["file_name"] == "lost.bin")
    assert lost_node["sha1"] == _sha1_upper(payload2)
    assert lost_node["size"] == len(payload2)

    # 3) generic request fault with path filter
    server.fail_next_requests(1, status=503, path_contains="/open/ufile/files")
    injected = request(base, "GET", "/open/ufile/files?cid=0", headers=auth)
    assert injected.status == 503
    assert injected.json()["code"] == 503
    healthy = request(base, "GET", "/open/ufile/files?cid=0", headers=auth)
    assert healthy.status == 200
    assert healthy.json()["state"] is True


def test_delayed_file_visibility(server: Fake115Server):
    base = server.base_url
    auth = _bearer(server)
    folder_id = server.add_folder("delayed-visibility")
    payload = b"visible soon" * 20
    sha1 = _sha1_upper(payload)
    server.delay_file_visibility(0.2)

    init = request(
        base,
        "POST",
        "/open/upload/init",
        form={
            "file_name": "delayed.bin",
            "file_size": str(len(payload)),
            "target": f"U_1_{folder_id}",
            "fileid": sha1,
        },
        headers=auth,
    ).json()
    bucket, object_key = init["data"]["bucket"], init["data"]["object"]
    oss = OssClient(server)
    assert oss.put_object(bucket, object_key, payload).status == 200

    children = server.list_children(folder_id)
    assert len(children) == 1
    file_id = children[0]["file_id"]

    listed = request(
        base,
        "GET",
        "/open/ufile/files?" + urllib.parse.urlencode({"cid": folder_id}),
        headers=auth,
    ).json()
    assert listed["count"] == 0
    hidden = request(
        base,
        "GET",
        f"/open/folder/get_info?file_id={file_id}",
        headers=auth,
    ).json()
    assert hidden["state"] is False
    assert hidden["code"] == 20004
    time.sleep(0.25)
    listed_after = request(
        base,
        "GET",
        "/open/ufile/files?" + urllib.parse.urlencode({"cid": folder_id}),
        headers=auth,
    ).json()
    assert listed_after["count"] == 1
    shown = request(
        base,
        "GET",
        f"/open/folder/get_info?file_id={file_id}",
        headers=auth,
    ).json()
    assert shown["state"] is True
    assert shown["data"]["sha1"] == sha1


# ---------------------------------------------------------------------------
# Miscellaneous
# ---------------------------------------------------------------------------
def test_unknown_routes_and_oss_signature(server: Fake115Server):
    base = server.base_url
    auth = _bearer(server)
    missing = request(base, "GET", "/open/does-not-exist", headers=auth)
    assert missing.status == 404
    assert missing.json()["code"] == 404

    bad_oss = request(
        base,
        "PUT",
        "/fhnfile/whatever",
        body=b"x",
        headers={
            "Date": formatdate(usegmt=True),
            "Content-Type": "application/octet-stream",
            "Authorization": "OSS unknown:not-a-signature",
        },
    )
    assert bad_oss.status == 403
    error = bad_oss.xml_root()
    assert error.tag == "Error"
    assert error.findtext("Code") == "SignatureDoesNotMatch"


def test_start_stop_is_clean_and_idempotent():
    server = Fake115Server()
    base = server.start()
    assert base.startswith("http://127.0.0.1:")
    assert server.base_url == base
    assert server.start() == base
    server.stop()
    server.stop()
