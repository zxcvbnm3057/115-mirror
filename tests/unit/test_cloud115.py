import hashlib
from dataclasses import replace

import httpx
import pytest

from app.cloud115.api import UploadInit
from app.cloud115.download import DownloadState, _content_range_start, _sha1_file
from app.cloud115.oss import OssClient, OssCredentials
from app.cloud115.token import TokenManager, TokenStore
from app.cloud115.upload import UploadManager, UploadRequest
from app.config import load_settings
from app.errors import AuthRequiredError, ValidationError
from app.utils.streams import BytesPayloadSource


def settings_for(tmp_path, **overrides):
    base = load_settings()
    cloud = replace(
        base.cloud115,
        app_id="app",
        app_secret="secret",
        redirect_uri="http://localhost/cb",
        token_file=tmp_path / "tokens.json",
        max_retries=0,
        backoff_base_seconds=0.0,
        upload_visibility_attempts=1,
        upload_visibility_delay_seconds=0.0,
        multipart_threshold_bytes=1024,
        multipart_part_size_bytes=512,
        max_parts=100,
        min_part_size_bytes=1,
    )
    for key, value in overrides.items():
        cloud = replace(cloud, **{key: value})
    return replace(base, cloud115=cloud)


def test_exchange_and_refresh(tmp_path):
    calls = []
    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("authCodeToToken"):
            body = request.content.decode()
            assert "code=abc" in body
            return httpx.Response(200, json={"state":1,"code":0,"message":"","data":{"access_token":"a1","refresh_token":"r1","expires_in":7200}})
        if request.url.path.endswith("refreshToken"):
            body = request.content.decode()
            assert "refresh_token=r1" in body
            return httpx.Response(200, json={"state":1,"code":0,"message":"","data":{"access_token":"a2","refresh_token":"r2","expires_in":7200}})
        return httpx.Response(404)
    settings = settings_for(tmp_path)
    client = httpx.Client(transport=httpx.MockTransport(handler))
    tm = TokenManager(settings.cloud115, http=client, min_refresh_interval_seconds=0)
    tokens = tm.exchange_code("abc")
    assert tokens.access_token == "a1"
    assert tm.status()["authorized"] is True
    assert tm.get_access_token() == "a1"
    new = tm.refresh()
    assert new.access_token == "a2" and new.refresh_token == "r2"
    assert tm.get_access_token() == "a2"
    # refresh was serialized and stored atomically
    loaded = TokenStore(tmp_path / "tokens.json").load()
    assert loaded and loaded.refresh_token == "r2"
    assert calls == ["/open/authCodeToToken", "/open/refreshToken"]


def test_terminal_refresh_stops_retrying(tmp_path):
    calls = []
    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("authCodeToToken"):
            return httpx.Response(200, json={"state":1,"code":0,"data":{"access_token":"a1","refresh_token":"r1","expires_in":1}})
        return httpx.Response(200, json={"state":0,"code":40140119,"message":"expired"})
    settings = settings_for(tmp_path)
    tm = TokenManager(settings.cloud115, http=httpx.Client(transport=httpx.MockTransport(handler)), refresh_margin_seconds=0, min_refresh_interval_seconds=0)
    tm.exchange_code("abc")
    with pytest.raises(AuthRequiredError):
        tm.refresh()
    assert tm.status()["auth_required"] is True
    before = len(calls)
    with pytest.raises(AuthRequiredError):
        tm.get_access_token()
    assert len(calls) == before


def test_state_mismatch(tmp_path):
    settings = settings_for(tmp_path)
    tm = TokenManager(settings.cloud115, http=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(500))))
    with pytest.raises(ValidationError):
        tm.exchange_code("abc", state="x", expected_state="y")


def test_upload_request_validation(tmp_path):
    source = BytesPayloadSource(b"hello")
    sha1 = hashlib.sha1(b"hello").hexdigest().upper()
    with pytest.raises(ValidationError):
        UploadRequest("bad/name", "0", source, sha1)
    with pytest.raises(ValidationError):
        UploadRequest("ok", "0", source, "not-a-sha1")
    req = UploadRequest("ok", "0", source, sha1)
    assert req.size == 5


class FakeUploadClient:
    def __init__(self, settings):
        self.settings = settings
        self.calls = []
    def upload_init(self, **kwargs):
        self.calls.append(kwargs)
        if len(self.calls) == 1:
            return UploadInit(status=6, code=701, pick_code="p", target="U_1_0", bucket="", object_key="", endpoint="", callback=None, sign_key="k1", sign_check="0-9", file_id="")
        return UploadInit(status=1, code=0, pick_code="p", target="U_1_0", bucket="b", object_key="o", endpoint="http://x", callback=None, sign_key="", sign_check="", file_id="")
    def folder_info(self, file_id):
        raise AssertionError("not reached")


def test_sign_challenge_range(tmp_path):
    settings = settings_for(tmp_path)
    client = FakeUploadClient(settings.cloud115)
    manager = UploadManager(client, settings=settings.cloud115)
    try:
        data = b"0123456789abcdef"
        req = UploadRequest("f", "0", BytesPayloadSource(data), hashlib.sha1(data).hexdigest().upper())
        init = manager._init_with_sign(req)
        assert init.status == 1
        assert client.calls[1]["sign_val"] == hashlib.sha1(data[:10]).hexdigest().upper()
        assert client.calls[1]["sign_key"] == "k1"
    finally:
        manager.close()


def test_plan_parts(tmp_path):
    settings = settings_for(tmp_path)
    manager = UploadManager(FakeUploadClient(settings.cloud115), settings=settings.cloud115)
    try:
        parts = manager.plan_parts(1200)
        assert [p[2] for p in parts] == [512, 512, 176]
        assert [p[0] for p in parts] == [1,2,3]
        with pytest.raises(ValidationError):
            manager.plan_parts(0)
    finally:
        manager.close()


def test_oss_signing(tmp_path):
    settings = settings_for(tmp_path)
    creds = OssCredentials(endpoint="https://up-file.115.com", bucket="fhnfile", access_key_id="AK", access_key_secret="SK", security_token="TOK")
    client = OssClient(settings.cloud115, creds)
    try:
        headers = client._sign("PUT", "a/b.bin", {"Date":"Thu, 01 Jan 2026 00:00:00 GMT","Content-Type":"application/octet-stream"}, ())
        assert headers["Authorization"].startswith("OSS AK:")
        assert headers["x-oss-security-token"] == "TOK"
        url = client._object_url("a/b.bin")
        assert url == "https://up-file.115.com/fhnfile/a/b.bin"
        url2 = client._object_url("a/b.bin", (("partNumber","1"),("uploadId","u1")))
        assert "?" in url2 and "partNumber=1" in url2
    finally:
        client.close()


def test_folder_iteration_rejects_empty_page_before_list_end(monkeypatch):
    from app.cloud115.api import FilePage, Open115Client
    from app.errors import UpstreamError

    client = object.__new__(Open115Client)
    monkeypatch.setattr(client, "list_files", lambda *_args, **_kwargs: FilePage((), 1, 0, 1150))
    with pytest.raises(UpstreamError, match="incomplete"):
        list(client.iter_folder("folder"))


def test_download_helpers(tmp_path):
    assert _content_range_start("bytes 10-19/100") == 10
    assert _content_range_start(None) is None
    p = tmp_path / "x"
    p.write_bytes(b"abc")
    assert _sha1_file(p) == hashlib.sha1(b"abc").hexdigest().upper()
    st = DownloadState.from_dict({"version":1,"file_id":"1","size":3,"sha1":"AA","offset":3,"file_name":"x"})
    assert st and st.offset == 3
    assert DownloadState.from_dict({"version": 99}) is None


def test_business_rate_limit_is_retried(tmp_path):
    calls = []
    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if len(calls) <= 2:
            return httpx.Response(200, json={"state": False, "code": 40140117, "message": "访问上限"})
        return httpx.Response(200, json={
            "state": True, "code": 0, "data": {
                "user_id": 1, "user_name": "u",
                "rt_space_info": {"all_total": {"size": 100}, "all_remain": {"size": 50}},
                "vip_info": {"level_name": "VIP"},
            }
        })
    settings = settings_for(
        tmp_path,
        rate_limit_max_attempts=4,
        rate_limit_base_delay_seconds=0.01,
        rate_limit_max_delay_seconds=0.05,
        rate_limit_jitter_seconds=0.0,
    )
    from app.cloud115.token import TokenManager, TokenSet, TokenStore
    TokenStore(settings.cloud115.token_file).save(
        TokenSet("a", "r", 9999999999.0, 1.0, 1.0)
    )
    tm = TokenManager(settings.cloud115)
    from app.cloud115.api import Open115Client
    client = Open115Client(
        settings.cloud115, tokens=tm,
        http=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    try:
        info = client.user_info()
        assert info.user_name == "u"
        assert len(calls) == 3
        assert client.scheduler.rate_limit_events == 2
    finally:
        client.close()
