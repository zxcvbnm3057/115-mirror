from __future__ import annotations

import hashlib
import json
import os
from dataclasses import replace

import pytest

from app.cloud115.api import Open115Client
from app.cloud115.download import DownloadManager, DownloadState
from app.cloud115.errors import RemoteNotFoundError
from app.cloud115.storage import Cloud115ObjectStorage
from app.cloud115.token import TokenManager
from app.cloud115.upload import UploadManager, UploadRequest
from app.config import load_settings
from app.errors import ConflictError, ObjectLimitError, ValidationError
from app.utils.streams import BytesPayloadSource
from tests.fake115 import Fake115Config, Fake115Server


@pytest.fixture()
def fake115(tmp_path):
    server = Fake115Server(
        Fake115Config(
            app_id="app",
            app_secret="secret",
            redirect_uri="http://localhost/cb",
            enable_sign_challenge=False,
            refresh_min_interval_seconds=0.0,
        )
    )
    base = server.start()
    base_settings = load_settings()
    cloud = replace(
        base_settings.cloud115,
        app_id="app",
        app_secret="secret",
        redirect_uri="http://localhost/cb",
        api_base=base,
        passport_base=base,
        token_file=tmp_path / "tokens.json",
        multipart_threshold_bytes=1024,
        multipart_part_size_bytes=512,
        min_part_size_bytes=1,
        max_parts=100,
        upload_visibility_attempts=4,
        upload_visibility_delay_seconds=0.05,
        max_retries=2,
        backoff_base_seconds=0.01,
        account_concurrency=1,
        download_concurrency=1,
        rate_limit_max_attempts=4,
        rate_limit_base_delay_seconds=0.01,
        rate_limit_max_delay_seconds=0.05,
        rate_limit_jitter_seconds=0.0,
    )
    code = server.issue_authorization_code()
    tokens = TokenManager(cloud)
    tokens.exchange_code(code)
    client = Open115Client(cloud, tokens=tokens)
    uploader = UploadManager(client, settings=cloud)
    downloader = DownloadManager(client, settings=cloud)
    storage = Cloud115ObjectStorage(client, uploader, downloader)
    folder = client.folder_add("0", "tests")
    try:
        yield {
            "server": server,
            "cloud": cloud,
            "client": client,
            "uploader": uploader,
            "downloader": downloader,
            "storage": storage,
            "folder": folder,
            "tokens": tokens,
        }
    finally:
        client.close()
        uploader.close()
        downloader.close()
        tokens.close()
        server.stop()


def test_oauth_refresh_and_user_info(fake115):
    client = fake115["client"]
    tokens = fake115["tokens"]
    info = client.user_info()
    assert info.user_name
    old_access = tokens.get_access_token()
    tokens.refresh(force=True)
    new_access = tokens.get_access_token()
    assert new_access != old_access
    # The rotated access token works; the old one is rejected by the fake.
    assert client.user_info().user_name


def test_upload_put_multipart_download_and_delete(fake115):
    storage = fake115["storage"]
    client = fake115["client"]
    folder = fake115["folder"]
    data = os.urandom(3000)
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    info = storage.upload_bytes(folder.file_id, "small.bin", data, expected_sha1=sha1)
    assert info.size == len(data) and info.sha1 == sha1
    assert storage.download_bytes(info.file_id, expected_size=len(data), expected_sha1=sha1) == data
    rng = b"".join(
        fake115["downloader"].iter_range(
            info.file_id, 123, 456, expected_total_size=len(data), expected_sha1=sha1
        )
    )
    assert rng == data[123 : 123 + 456]

    big = os.urandom(5000)
    big_sha = hashlib.sha1(big, usedforsecurity=False).hexdigest().upper()
    result = fake115["uploader"].upload(
        UploadRequest("multi.bin", folder.file_id, BytesPayloadSource(big), big_sha)
    )
    assert result.method == "multipart"
    assert storage.download_bytes(
        result.file_id, expected_size=len(big), expected_sha1=big_sha
    ) == big

    client.delete_files(folder.file_id, [info.file_id, result.file_id])
    with pytest.raises(RemoteNotFoundError):
        client.folder_info(info.file_id)


def test_upload_sign_challenge(fake115):
    server = fake115["server"]
    client = fake115["client"]
    uploader = fake115["uploader"]
    folder = fake115["folder"]
    data = b"sign-challenge-" + os.urandom(300)
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    server.seed_blob(sha1, data)
    server.config.enable_sign_challenge = True
    result = uploader.upload(
        UploadRequest("signed.bin", folder.file_id, BytesPayloadSource(data), sha1)
    )
    assert result.file_id
    client.delete_files(folder.file_id, [result.file_id])


def test_download_resume_from_partial(fake115, tmp_path):
    storage = fake115["storage"]
    downloader = fake115["downloader"]
    folder = fake115["folder"]
    data = os.urandom(20000)
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    info = storage.upload_bytes(folder.file_id, "resume.bin", data, expected_sha1=sha1)
    target = tmp_path / "out.bin"
    part = target.with_name("out.bin.part")
    state = target.with_name("out.bin.part.json")
    part.write_bytes(data[:7000])
    state.write_text(
        json.dumps(
            DownloadState(
                file_id=info.file_id,
                size=len(data),
                sha1=sha1,
                offset=7000,
            ).to_dict()
        )
    )
    result = downloader.download_file(
        info.file_id,
        target,
        expected_size=len(data),
        expected_sha1=sha1,
    )
    assert result.path == target and target.read_bytes() == data
    assert result.resumed_from == 7000
    assert not part.exists() and not state.exists()


def test_upload_resume_same_process(fake115):
    client = fake115["client"]
    uploader = fake115["uploader"]
    storage = fake115["storage"]
    folder = fake115["folder"]
    cloud = fake115["cloud"]
    data = os.urandom(2500)
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    init = client.upload_init(
        file_name="resume-upload.bin",
        file_size=len(data),
        target_folder_id=folder.file_id,
        file_sha1=sha1,
    )
    assert init.status == 1 and init.pick_code
    token = client.upload_get_token()
    from app.cloud115.oss import OssClient, OssCredentials
    from app.cloud115.upload import ResumeState

    oss = OssClient(
        cloud,
        OssCredentials(
            endpoint=init.endpoint or token.endpoint,
            bucket=init.bucket,
            access_key_id=token.access_key_id,
            access_key_secret=token.access_key_secret,
            security_token=token.security_token,
        ),
    )
    try:
        upload_id = oss.initiate_multipart(
            init.object_key, callback=init.callback.as_headers()
        )
        oss.upload_part(
            init.object_key,
            upload_id,
            1,
            lambda: iter([data[:512]]),
            length=512,
        )
    finally:
        oss.close()
    state = ResumeState(
        pick_code=init.pick_code,
        upload_id=upload_id,
        object_key=init.object_key,
        bucket=init.bucket,
        endpoint=init.endpoint or token.endpoint,
        file_size=len(data),
        parent_id=folder.file_id,
        file_sha1=sha1,
    )
    result = uploader.upload(
        UploadRequest(
            "resume-upload.bin",
            folder.file_id,
            BytesPayloadSource(data),
            sha1,
        ),
        resume=state,
    )
    assert result.method == "resumed"
    assert storage.download_bytes(result.file_id, expected_size=len(data), expected_sha1=sha1) == data


def test_lost_complete_response_is_reconciled(fake115):
    uploader = fake115["uploader"]
    storage = fake115["storage"]
    folder = fake115["folder"]
    fake115["server"].drop_next_complete_response()
    data = os.urandom(3000)
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    result = uploader.upload(
        UploadRequest("lost-complete.bin", folder.file_id, BytesPayloadSource(data), sha1)
    )
    assert result.file_id
    assert storage.download_bytes(
        result.file_id, expected_size=len(data), expected_sha1=sha1
    ) == data


def test_upload_planning_limits(fake115):
    uploader = fake115["uploader"]
    with pytest.raises(ValidationError):
        uploader.plan_parts(0)
    huge = uploader.settings.max_object_size_bytes + 1
    with pytest.raises(ObjectLimitError):
        uploader.plan_parts(huge)
    # The configured test part size is 512 bytes.
    assert uploader.plan_parts(1000) == [(1, 0, 512), (2, 512, 488)]


def test_zero_byte_upload_rejected(fake115):
    from app.cloud115.upload import UploadRequest
    from app.utils.streams import BytesPayloadSource

    with pytest.raises(ValidationError):
        fake115["uploader"].upload(
            UploadRequest(
                "zero.bin",
                fake115["folder"].file_id,
                BytesPayloadSource(b""),
                hashlib.sha1(b"", usedforsecurity=False).hexdigest().upper(),
            )
        )


def test_duplicate_remote_names_are_a_conflict(fake115):
    from app.cloud115.upload import UploadRequest
    from app.utils.streams import BytesPayloadSource

    folder = fake115["folder"]
    server = fake115["server"]
    data = b"duplicate-content"
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    # Two identical existing nodes with the same name make lookup ambiguous.
    server.add_file("ambiguous.bin", data, folder.file_id)
    server.add_file("ambiguous.bin", data, folder.file_id)
    with pytest.raises(ConflictError):
        fake115["uploader"].upload(
            UploadRequest(
                "ambiguous.bin", folder.file_id, BytesPayloadSource(data), sha1
            )
        )


def test_download_url_expiry_is_refetched(fake115, tmp_path):
    # The fake server's URL TTL is short; the downloader must obtain a new URL
    # and resume from the partially written file.
    fake115["server"].config.download_url_ttl = 1
    folder = fake115["folder"]
    data = os.urandom(5000)
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    info = fake115["storage"].upload_bytes(
        folder.file_id, "expiring.bin", data, expected_sha1=sha1
    )
    import time

    time.sleep(1.2)
    target = tmp_path / "expiring.bin"
    result = fake115["downloader"].download_file(
        info.file_id, target, expected_size=len(data), expected_sha1=sha1
    )
    assert result.path == target and target.read_bytes() == data


def test_read_request_retries_transient_http(fake115):
    fake115["server"].fail_next_requests(1, status=503, path_contains="/open/user/info")
    assert fake115["client"].user_info().user_name


def test_http_429_is_retried_with_backoff(fake115):
    fake115["server"].fail_next_requests(
        2, status=429, path_contains="/open/user/info"
    )
    assert fake115["client"].user_info().user_name
    assert fake115["client"].scheduler.rate_limit_events >= 1


def test_oss_429_participates_in_account_queue(fake115):
    fake115["server"].fail_next_requests(
        1, status=429, path_contains="/fhnfile/"
    )
    data = os.urandom(3000)
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    result = fake115["uploader"].upload(
        UploadRequest("oss-429.bin", fake115["folder"].file_id, BytesPayloadSource(data), sha1)
    )
    assert result.file_id
