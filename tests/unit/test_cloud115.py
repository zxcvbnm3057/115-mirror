import base64
import hashlib
import json
import threading
import time
from dataclasses import replace
from email.utils import formatdate

import httpx
import pytest

from app.cloud115.api import DriveEntry, Open115Client, UploadInit, UploadToken
from app.cloud115.download import DownloadState, _content_range_start, _sha1_file
from app.cloud115.errors import OssPermanentError, UploadVerificationError
from app.cloud115.models import CallbackData
from app.cloud115.oss import OssClient, OssCredentials
from app.cloud115.token import TokenManager, TokenSet, TokenStore
from app.cloud115.upload import (
    InMemoryUploadLedger,
    UploadCallbackFailedError,
    UploadManager,
    UploadRequest,
)
from app.config import load_settings
from app.errors import (
    AuthRequiredError,
    RateLimitedError,
    UpstreamError,
    ValidationError,
)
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
            return httpx.Response(200, json={"state": False, "code": 123, "message": "访问上限"})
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
    TokenStore(settings.cloud115.token_file).save(
        TokenSet("a", "r", 9999999999.0, 1.0, 1.0)
    )
    tm = TokenManager(settings.cloud115)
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


def _seed_token(settings, *, expires_at=9999999999.0):
    TokenStore(settings.token_file).save(TokenSet("fake-access", "fake-refresh", expires_at, 1.0, 1.0))


@pytest.mark.parametrize("source", ["http", "business", "oss"])
def test_final_rejection_blocks_already_queued_cross_service_request(tmp_path, source):
    cloud = settings_for(
        tmp_path, max_retries=5, api_min_interval_seconds=0,
        rate_limit_max_attempts=1, rate_limit_max_delay_seconds=0.01,
        rate_limit_jitter_seconds=0,
    ).cloud115
    _seed_token(cloud)
    first = threading.Event()
    release = threading.Event()
    calls = []
    results = {}
    rejected_at = []

    def handler(request):
        calls.append((request.url.host, time.monotonic()))
        if len(calls) > 1:
            if request.url.host == "oss.example.test":
                return httpx.Response(200, headers={"etag": "fake-etag"})
            return httpx.Response(200, json={"state": True, "data": {"user_name": "fake"}})
        first.set()
        assert release.wait(2)
        rejected_at.append(time.monotonic())
        headers = {"Retry-After": "0.12"}
        if source == "http":
            return httpx.Response(429, headers=headers)
        if source == "business":
            return httpx.Response(200, headers=headers, json={
                "state": False, "code": 123,
                "message": "TOO MANY REQUESTS with fake secret echoed",
            })
        return httpx.Response(503, headers=headers, text="<Error><Code>SlowDown</Code></Error>")

    def invoke(name, operation):
        try:
            results[name] = operation()
        except Exception as exc:  # forward the worker outcome to the test thread
            results[name] = exc

    with httpx.Client(transport=httpx.MockTransport(handler)) as http, Open115Client(cloud, http=http) as api:
        creds = OssCredentials("https://oss.example.test", "bucket", "ak", "sk", "sts")
        with OssClient(cloud, creds, http=http, scheduler=api.scheduler) as oss:
            def put_object():
                return oss.put_object("private-object-key", lambda: [b"x"], length=1)

            operations = (put_object, api.user_info) if source == "oss" else (api.user_info, put_object)
            a = threading.Thread(target=invoke, args=("first", operations[0]))
            b = threading.Thread(target=invoke, args=("next", operations[1]))
            a.start()
            try:
                assert first.wait(2)
                b.start()
                until = time.monotonic() + 2
                while api.scheduler.stats()["queued_tickets"] < 2 and time.monotonic() < until:
                    time.sleep(0.001)
                assert api.scheduler.stats()["queued_tickets"] == 2
            finally:
                release.set()
                a.join(2)
                if b.ident is not None:
                    b.join(2)
            assert not a.is_alive() and not b.is_alive()
            assert isinstance(results["first"], RateLimitedError)
            error = results["first"]
            assert error.retry_after >= 0.119
            assert error.upstream_code == {"http": 429, "business": 123, "oss": "SlowDown"}[source]
            assert error.details["endpoint"] == ("OSS:PutObject" if source == "oss" else "/open/user/info")
            assert "fake secret" not in str(error)
            assert not isinstance(results["next"], Exception)
            assert len(calls) == 2
            assert calls[1][1] - rejected_at[0] >= 0.119
            assert api.scheduler.rate_limit_events == 1
            assert api.scheduler.retry_events == 0


@pytest.mark.parametrize("response_status", [429, 500, "timeout", "stale_rejected", "needs_refresh"])
def test_dashboard_mode_skips_retries_and_refresh_and_caps_timeouts(tmp_path, response_status):
    cloud = settings_for(tmp_path, max_retries=4, rate_limit_max_attempts=5).cloud115
    _seed_token(cloud, expires_at=1 if response_status == "needs_refresh" else 9999999999.0)
    calls = []

    def handler(request):
        calls.append(request.url.path)
        assert set(request.extensions["timeout"].values()) == {5.0}
        if response_status == 429:
            # Date form exceeds the configured local cap and must survive it.
            retry_after = formatdate(time.time() + 120, usegmt=True)
            return httpx.Response(429, headers={"Retry-After": retry_after})
        if response_status == "timeout":
            raise httpx.ReadTimeout("fake timeout", request=request)
        if response_status == "stale_rejected":
            return httpx.Response(200, json={"state": False, "code": 40140126})
        return httpx.Response(500)

    with (
        httpx.Client(transport=httpx.MockTransport(handler), timeout=60) as http,
        TokenManager(cloud, http=http) as tokens,
        Open115Client(cloud, tokens=tokens, http=http) as api,
    ):
        with api.scheduler.fail_fast_on_cooldown(), pytest.raises(UpstreamError):
            api.user_info()
        assert calls == ([] if response_status == "needs_refresh" else ["/open/user/info"])
        assert api.scheduler.retry_events == 0
        if response_status == 429:
            assert api.scheduler.cooldown_remaining() > 118
            with api.scheduler.fail_fast_on_cooldown(), pytest.raises(RateLimitedError):
                api.user_info()
            assert calls == ["/open/user/info"]


def test_non_throttle_business_and_oss_errors_do_not_open_cooldown(tmp_path):
    cloud = settings_for(tmp_path, max_retries=4).cloud115
    _seed_token(cloud)
    calls = []

    def handler(request):
        calls.append(request.url.host)
        if request.url.host == "oss.example.test":
            return httpx.Response(403, text="<Error><Code>AccessDenied</Code></Error>")
        return httpx.Response(200, json={"state": False, "code": 123, "message": "Too many files"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as http, Open115Client(cloud, http=http) as api:
        with pytest.raises(UpstreamError, match="Too many files") as raised:
            api.user_info()
        assert not isinstance(raised.value, RateLimitedError)
        creds = OssCredentials("https://oss.example.test", "bucket", "ak", "sk", "sts")
        with (
            OssClient(cloud, creds, http=http, scheduler=api.scheduler) as oss,
            pytest.raises(OssPermanentError, match="AccessDenied"),
        ):
            oss.put_object("private-object-key", lambda: [b"x"], length=1)
        assert len(calls) == 2
        assert api.scheduler.stats()["rate_limit_events"] == 0


def test_passport_retry_after_survives_a_new_refresh_call(tmp_path):
    cloud = settings_for(tmp_path, max_retries=4).cloud115
    _seed_token(cloud, expires_at=1)
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(429, headers={"Retry-After": "90"})

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as http,
        TokenManager(cloud, http=http) as tokens,
        Open115Client(cloud, tokens=tokens, http=http) as api,
    ):
        with pytest.raises(RateLimitedError) as raised:
            api.user_info()
        assert raised.value.retry_after == 90
        assert api.scheduler.cooldown_remaining() > 89
        with pytest.raises(RateLimitedError):
            tokens.refresh(force=True)
        assert calls == ["/open/refreshToken"]


@pytest.mark.parametrize("endpoint", ["api", "passport"])
def test_documented_refresh_throttle_cools_for_at_least_sixty_seconds(tmp_path, endpoint):
    cloud = settings_for(tmp_path, rate_limit_max_attempts=1, rate_limit_max_delay_seconds=1).cloud115
    _seed_token(cloud, expires_at=1 if endpoint == "passport" else 9999999999.0)

    def handler(_request):
        return httpx.Response(200, json={"state": False, "code": 40140117})

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as http,
        TokenManager(cloud, http=http) as tokens,
        Open115Client(cloud, tokens=tokens, http=http) as api,
    ):
        with pytest.raises(RateLimitedError) as raised:
            api.user_info()
        assert api.scheduler.cooldown_remaining() > 59
    assert raised.value.upstream_code == 40140117
    assert raised.value.retry_after == 60


def test_upload_generic_retry_does_not_repeat_rate_limited_operation(tmp_path):
    cloud = settings_for(tmp_path, max_retries=4).cloud115
    times_called = 0

    def operation():
        nonlocal times_called
        times_called += 1
        raise RateLimitedError(retry_after=50)

    with UploadManager(FakeUploadClient(cloud), settings=cloud) as manager, pytest.raises(RateLimitedError):
        manager._oss_retry(operation)
    assert times_called == 1


def test_verification_rate_limit_keeps_instant_upload_uncertain(tmp_path):
    cloud = settings_for(tmp_path, upload_visibility_attempts=4).cloud115
    calls = []

    class InstantClient(FakeUploadClient):
        def upload_init(self, **kwargs):
            return UploadInit(2, 0, "fake-pick", "U_1_0", "", "", "", None, "", "", "fake-id")

        def folder_info(self, file_id):
            calls.append(file_id)
            raise RateLimitedError(retry_after=120)

    payload = b"fake"
    request = UploadRequest("file", "0", BytesPayloadSource(payload), hashlib.sha1(payload).hexdigest())
    ledger = InMemoryUploadLedger()
    with UploadManager(InstantClient(cloud), settings=cloud) as manager, pytest.raises(RateLimitedError):
        manager.upload(request, ledger=ledger)
    assert calls == ["fake-id"]
    assert ledger.uncertain
    assert ledger.result is None


def test_folder_create_rejection_does_not_trigger_reconciliation(tmp_path):
    cloud = settings_for(tmp_path, rate_limit_max_attempts=1).cloud115
    _seed_token(cloud)
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if len(calls) == 1:
            return httpx.Response(200, json={"state": True, "data": [], "count": 0})
        assert request.url.path == "/open/folder/add"
        return httpx.Response(429, headers={"Retry-After": "90"})

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as http,
        Open115Client(cloud, http=http) as api,
        pytest.raises(RateLimitedError),
    ):
        api.ensure_folder("0", "fake-folder")
    assert calls == ["/open/ufile/files", "/open/folder/add"]


def test_folder_duplicate_name_reconciles_existing_folder(tmp_path):
    cloud = settings_for(
        tmp_path, upload_visibility_attempts=1, upload_visibility_delay_seconds=0.0
    ).cloud115
    _seed_token(cloud)
    calls = []

    def handler(request):
        path = request.url.path
        calls.append(path)
        if path == "/open/ufile/files":
            listings = calls.count("/open/ufile/files")
            if listings == 1:
                return httpx.Response(200, json={"state": True, "data": [], "count": 0})
            return httpx.Response(
                200,
                json={
                    "state": True,
                    "count": 1,
                    "data": [{"fid": "999", "fn": "fake-folder", "fc": "0", "pid": "0"}],
                },
            )
        if path == "/open/folder/add":
            return httpx.Response(
                200,
                json={"state": False, "code": 20003, "message": "很抱歉，该目录名称已存在。"},
            )
        if path == "/open/folder/get_info":
            return httpx.Response(
                200,
                json={
                    "state": True,
                    "data": {
                        "file_id": "999",
                        "file_name": "fake-folder",
                        "file_category": "0",
                    },
                },
            )
        return httpx.Response(404)

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as http,
        Open115Client(cloud, http=http) as api,
    ):
        folder = api.ensure_folder("0", "fake-folder")
    assert folder.file_id == "999" and folder.is_folder is True
    assert "/open/folder/add" in calls


def test_folder_listing_requests_directories(tmp_path):
    cloud = settings_for(tmp_path).cloud115
    _seed_token(cloud)
    seen = {}

    def handler(request):
        seen.update(dict(request.url.params))
        return httpx.Response(200, json={"state": True, "data": [], "count": 0})

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as http,
        Open115Client(cloud, http=http) as api,
    ):
        api.list_files("0")
    assert seen.get("show_dir") == "1"


def test_callback_base64_is_not_double_encoded():
    raw = json.dumps(
        {"callbackUrl": "https://uplb.115.com/3.0/samplecompleteupload.php",
         "callbackBody": "sha1=${sha1}"}
    ).encode()
    padded = base64.b64encode(raw).decode()
    unpadded = padded.rstrip("=")
    assert OssClient._encode_callback(padded) == padded
    assert OssClient._encode_callback(unpadded) == padded
    assert OssClient._encode_callback(f"  {padded}\n") == padded


class _CallbackRetryOss:
    def __init__(self, *, fail_forever: bool = False):
        self.calls = 0
        self.fail_forever = fail_forever

    def put_object(self, *args, **kwargs):
        self.calls += 1
        if self.fail_forever or self.calls == 1:
            raise OssPermanentError(
                "OSS 203 CallbackFailed: Error status : -1.OSS can not connect "
                "to your callbackUrl, please check it.",
                upstream_code="CallbackFailed",
                http_status=203,
            )
        return "etag"


class _CallbackRetryClient:
    def __init__(self, payload, sha1):
        self.payload = payload
        self.sha1 = sha1
        self.folder_calls = 0

    def upload_init(self, **kwargs):
        return UploadInit(
            status=1,
            code=0,
            pick_code="pick",
            target="U_1_0",
            bucket="bucket",
            object_key="object-key",
            endpoint="https://oss.example.test",
            callback=CallbackData("", ""),
            sign_key="",
            sign_check="",
            file_id="",
        )

    def upload_get_token(self, force: bool = False):
        return UploadToken(
            access_key_id="ak",
            access_key_secret="sk",
            security_token="sts",
            expiration=time.time() + 3600,
            endpoint="https://oss.example.test",
        )

    def iter_folder(self, parent_id):
        self.folder_calls += 1
        if self.folder_calls == 1:
            return iter(())
        return iter(
            [
                DriveEntry(
                    file_id="file-id",
                    parent_id="0",
                    name="file.bin",
                    is_folder=False,
                    size=len(self.payload),
                    sha1=self.sha1,
                    pick_code="pick",
                )
            ]
        )


def test_callback_failure_verifies_then_retries_transfer(tmp_path, monkeypatch):
    payload = b"callback-retry-payload"
    sha1 = hashlib.sha1(payload).hexdigest().upper()
    settings = settings_for(
        tmp_path,
        max_retries=1,
        upload_visibility_attempts=1,
        upload_visibility_delay_seconds=0.0,
    )
    client = _CallbackRetryClient(payload, sha1)
    oss = _CallbackRetryOss()
    sleeps = []
    with UploadManager(
        client,
        settings=settings.cloud115,
        sleep=sleeps.append,
    ) as manager:
        monkeypatch.setattr(manager, "_oss_client", lambda *args: oss)
        request = UploadRequest(
            "file.bin", "0", BytesPayloadSource(payload), sha1
        )
        ledger = InMemoryUploadLedger()
        result = manager.upload(request, ledger=ledger)
    assert oss.calls == 2
    assert result.file_id == "file-id"
    assert ledger.result is not None
    assert sleeps[-1] == 1.0


def test_callback_failure_after_last_retry_is_reported(tmp_path, monkeypatch):
    payload = b"callback-fails-again"
    sha1 = hashlib.sha1(payload).hexdigest().upper()
    settings = settings_for(
        tmp_path,
        max_retries=1,
        upload_visibility_attempts=1,
        upload_visibility_delay_seconds=0.0,
    )
    client = _CallbackRetryClient(payload, sha1)
    oss = _CallbackRetryOss(fail_forever=True)
    # Keep the verification empty so the retry path is exhausted.
    client.iter_folder = lambda parent_id: iter(())
    with UploadManager(
        client,
        settings=settings.cloud115,
        sleep=lambda seconds: None,
    ) as manager:
        monkeypatch.setattr(manager, "_oss_client", lambda *args: oss)
        request = UploadRequest(
            "file.bin", "0", BytesPayloadSource(payload), sha1
        )
        ledger = InMemoryUploadLedger()
        with pytest.raises(UploadCallbackFailedError, match="callback failed"):
            manager.upload(request, ledger=ledger)
    assert oss.calls == 2
    assert ledger.uncertain is True


class _EmptyVerifyClient:
    def iter_folder(self, parent_id):
        return iter(())


def test_verification_failure_includes_expected_identity(tmp_path):
    settings = settings_for(
        tmp_path,
        upload_visibility_attempts=1,
        upload_visibility_delay_seconds=0.0,
    )
    payload = b"verification-payload"
    sha1 = hashlib.sha1(payload).hexdigest().upper()
    manager = UploadManager(
        _EmptyVerifyClient(),
        settings=settings.cloud115,
        sleep=lambda seconds: None,
    )
    try:
        request = UploadRequest(
            "object.bin", "123456", BytesPayloadSource(payload), sha1
        )
        with pytest.raises(UploadVerificationError) as raised:
            manager._verify(request)
    finally:
        manager.close()
    message = str(raised.value)
    assert "object.bin" in message
    assert "123456" in message
    assert sha1 in message
    assert "after 1 attempt" in message
    assert raised.value.details["expected_sha1"] == sha1
    assert raised.value.details["expected_size"] == len(payload)
    assert raised.value.details["file_name"] == "object.bin"
