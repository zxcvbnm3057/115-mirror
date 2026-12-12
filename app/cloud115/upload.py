"""Resumable 115 upload pipeline.

The pipeline implements the documented upload flow:

1. compute ciphertext SHA1 (and optional first-128KiB PREID) outside this
   module and pass them in;
2. ``/open/upload/init`` -- handle instant uploads and the second-factor
   ``sign_check`` challenge (inclusive byte range, uppercase SHA1);
3. either accept the instant-upload result or upload to OSS via PutObject /
   Multipart using the scheduling response's endpoint, bucket and object key;
4. verify the resulting 115 file by one file-info query (parent, name, size and
   ciphertext SHA1) before the object is considered committed;
5. resume only compatible in-process Multipart sessions; unknown Complete
   outcomes are reconciled, never blindly retried.

A caller-supplied ledger records intent before remote writes so an interrupted
process can reconcile instead of guessing.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Protocol

import httpx

from app.cloud115.api import DriveEntry, Open115Client, UploadInit, UploadToken
from app.cloud115.errors import (
    OssError,
    OssPermanentError,
    OssTransientError,
    RemoteNotFoundError,
    UploadVerificationError,
)
from app.cloud115.models import CallbackData
from app.cloud115.oss import OssClient, OssCredentials, PartInfo
from app.config import Cloud115Settings
from app.errors import (
    ConflictError,
    ObjectLimitError,
    RateLimitedError,
    RemoteWriteUncertainError,
    TransientUpstreamError,
    UpstreamError,
    ValidationError,
)
from app.utils.streams import ByteRateLimiter, ProgressTracker, split_ranges

logger = logging.getLogger(__name__)

SHA1_HEX_CHARS = frozenset("0123456789abcdefABCDEF")


@dataclass(frozen=True, slots=True)
class UploadRequest:
    file_name: str
    parent_id: str
    source: Any  # app.utils.streams.PayloadSource
    sha1: str
    prefix_sha1: str = ""
    content_type: str = "application/octet-stream"
    topupload: int = 0
    operation_id: str = ""

    def __post_init__(self) -> None:
        if not self.file_name or "\x00" in self.file_name:
            raise ValidationError("file_name is required")
        if "/" in self.file_name or "\\" in self.file_name:
            raise ValidationError("file_name must not contain path separators")
        if not self.parent_id or not self.parent_id.isdigit():
            raise ValidationError("parent_id must be a decimal string")
        if len(self.sha1) != 40 or any(ch not in SHA1_HEX_CHARS for ch in self.sha1):
            raise ValidationError("sha1 must be a 40-character hex string")
        if self.prefix_sha1 and (
            len(self.prefix_sha1) != 40
            or any(ch not in SHA1_HEX_CHARS for ch in self.prefix_sha1)
        ):
            raise ValidationError("prefix_sha1 must be a 40-character hex string")
        if getattr(self.source, "size", -1) < 0:
            raise ValidationError("source has no valid size")

    @property
    def size(self) -> int:
        return int(self.source.size)

    @property
    def sha1_upper(self) -> str:
        return self.sha1.upper()


@dataclass(frozen=True, slots=True)
class ResumeState:
    """State persisted by a ledger for an in-process Multipart resume."""

    pick_code: str
    upload_id: str = ""
    object_key: str = ""
    bucket: str = ""
    endpoint: str = ""
    file_size: int = 0
    parent_id: str = ""
    file_sha1: str = ""


@dataclass(frozen=True, slots=True)
class UploadResult:
    file_id: str
    pick_code: str
    parent_id: str
    file_name: str
    size: int
    sha1: str
    method: str


class UploadCallbackFailedError(UpstreamError):
    """OSS stored the object but its completion callback did not reach 115."""

    code = "UPLOAD_CALLBACK_FAILED"
    http_status = 502
    retryable = True


class UploadLedger(Protocol):
    def started(self, request: UploadRequest) -> None: ...

    def initiated(self, request: UploadRequest, init: UploadInit) -> None: ...

    def multipart_started(
        self, request: UploadRequest, init: UploadInit, upload_id: str
    ) -> None: ...

    def verified(self, request: UploadRequest, result: UploadResult) -> None: ...

    def failed(
        self, request: UploadRequest, error: BaseException, *, uncertain: bool
    ) -> None: ...


class NullUploadLedger:
    def started(self, request: UploadRequest) -> None:
        return None

    def initiated(self, request: UploadRequest, init: UploadInit) -> None:
        return None

    def multipart_started(
        self, request: UploadRequest, init: UploadInit, upload_id: str
    ) -> None:
        return None

    def verified(self, request: UploadRequest, result: UploadResult) -> None:
        return None

    def failed(
        self, request: UploadRequest, error: BaseException, *, uncertain: bool
    ) -> None:
        return None


@dataclass
class InMemoryUploadLedger:
    events: list[tuple[str, Any]] = field(default_factory=list)
    upload_id: str = ""
    pick_code: str = ""
    result: UploadResult | None = None
    error: BaseException | None = None
    uncertain: bool = False

    def started(self, request: UploadRequest) -> None:
        self.events.append(("started", request.operation_id))

    def initiated(self, request: UploadRequest, init: UploadInit) -> None:
        self.pick_code = init.pick_code
        self.events.append(("initiated", init.status))

    def multipart_started(
        self, request: UploadRequest, init: UploadInit, upload_id: str
    ) -> None:
        self.upload_id = upload_id
        self.events.append(("multipart", upload_id))

    def verified(self, request: UploadRequest, result: UploadResult) -> None:
        self.result = result
        self.events.append(("verified", result.file_id))

    def failed(
        self, request: UploadRequest, error: BaseException, *, uncertain: bool
    ) -> None:
        self.error = error
        self.uncertain = uncertain
        self.events.append(("failed", type(error).__name__))


class UploadManager:
    def __init__(
        self,
        client: Open115Client,
        *,
        settings: Cloud115Settings | None = None,
        oss_http: httpx.Client | None = None,
        account_concurrency: int | None = None,
        rate_limiter: ByteRateLimiter | None = None,
        scheduler=None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.client = client
        self.settings = settings or client.settings
        self._owns_oss_http = oss_http is None
        self._oss_http = oss_http or httpx.Client(
            timeout=httpx.Timeout(
                connect=self.settings.connect_timeout_seconds,
                read=max(120.0, self.settings.request_timeout_seconds),
                write=max(120.0, self.settings.request_timeout_seconds),
                pool=30.0,
            ),
            follow_redirects=False,
            headers={"User-Agent": self.settings.user_agent},
        )
        concurrency = account_concurrency or self.settings.account_concurrency
        self._semaphore = threading.BoundedSemaphore(max(1, int(concurrency)))
        self._rate_limiter = rate_limiter
        self._scheduler = scheduler or getattr(client, "scheduler", None)
        self._rate_lock = threading.Lock()
        self._latency_lock = threading.Lock()
        self._latencies: deque[tuple[float, float]] = deque()
        self._sleep = sleep
        self._clock = clock

    def close(self) -> None:
        if self._owns_oss_http:
            self._oss_http.close()

    def _record_latency(self, seconds: float) -> None:
        now = time.monotonic()
        with self._latency_lock:
            self._latencies.append((now, max(0.0, float(seconds))))
            cutoff = now - 60.0
            while self._latencies and self._latencies[0][0] < cutoff:
                self._latencies.popleft()

    def latency_seconds(self) -> float:
        """Rolling average 115 API latency (``upload/init`` round trip)."""
        now = time.monotonic()
        with self._latency_lock:
            cutoff = now - 60.0
            while self._latencies and self._latencies[0][0] < cutoff:
                self._latencies.popleft()
            if not self._latencies:
                return 0.0
            return sum(value for _, value in self._latencies) / len(self._latencies)

    def __enter__(self) -> UploadManager:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -------------------------------------------------------------- planning
    def plan_parts(self, size: int) -> list[tuple[int, int, int]]:
        """Return ``(part_number, offset, length)`` for a Multipart upload."""
        if size <= 0:
            raise ValidationError("zero-byte objects are not uploaded")
        if size > self.settings.max_object_size_bytes:
            raise ObjectLimitError(
                f"object size {size} exceeds configured 115 limit "
                f"{self.settings.max_object_size_bytes}"
            )
        part_size = self.settings.multipart_part_size_bytes
        # Ensure the part count respects the platform limit before any write.
        needed = (size + part_size - 1) // part_size
        if needed > self.settings.max_parts:
            part_size = (size + self.settings.max_parts - 1) // self.settings.max_parts
        if part_size < self.settings.min_part_size_bytes:
            part_size = self.settings.min_part_size_bytes
        try:
            ranges = split_ranges(size, part_size, self.settings.max_parts)
        except ValueError as exc:
            raise ObjectLimitError(str(exc)) from exc
        return [
            (number, offset, length)
            for number, (offset, length) in enumerate(ranges, start=1)
        ]

    @property
    def needs_multipart(self) -> Callable[[int], bool]:
        return lambda size: size >= self.settings.multipart_threshold_bytes

    # ---------------------------------------------------------------- public
    def upload(
        self,
        request: UploadRequest,
        *,
        ledger: UploadLedger | None = None,
        resume: ResumeState | None = None,
        progress_callback: Callable[[int, int], None] | None = None,
    ) -> UploadResult:
        ledger = ledger or NullUploadLedger()
        if request.size <= 0:
            raise ValidationError("zero-byte objects are not uploaded")
        ledger.started(request)
        if resume is not None:
            result = self._try_resume(request, resume, ledger, progress_callback)
            if result is not None:
                return result
        try:
            init = self._init_with_sign(request)
        except BaseException as exc:
            ledger.failed(request, exc, uncertain=_uncertain(exc))
            raise
        ledger.initiated(request, init)
        if init.status == 2:
            try:
                result = self._verify(
                    request,
                    file_id=init.file_id,
                    pick_code=init.pick_code,
                    ledger=ledger,
                )
            except RateLimitedError as exc:
                ledger.failed(request, exc, uncertain=True)
                raise
            result = replace(result, method="instant")
            ledger.verified(request, result)
            return result
        if init.status != 1:
            error = UploadVerificationError(
                f"115 upload/init returned unexpected status {init.status} "
                f"(code {init.code}) for file_name={request.file_name!r}, "
                f"size={request.size}, target={init.target!r}, "
                f"pick_code={init.pick_code or '-'}, file_id={init.file_id or '-'}"
            )
            ledger.failed(request, error, uncertain=False)
            raise error
        # OSS can return HTTP 203 CallbackFailed after it has safely stored the
        # object.  If 115 did not register the file, retry the whole transfer
        # once: the callback endpoint is sometimes temporarily unreachable.
        callback_attempts = max(1, min(2, self.settings.max_retries + 1))
        for callback_attempt in range(callback_attempts):
            try:
                return self._transfer(request, init, ledger, progress_callback)
            except UploadCallbackFailedError as exc:
                if callback_attempt + 1 >= callback_attempts:
                    raise
                logger.warning(
                    "OSS callback failed for %s; retrying upload (%d/%d)",
                    request.file_name,
                    callback_attempt + 1,
                    callback_attempts,
                )
                self._sleep(max(1.0, self.settings.upload_visibility_delay_seconds))
                ledger.failed(request, exc, uncertain=True)
        raise AssertionError("unreachable")

    def resume_upload(
        self,
        request: UploadRequest,
        state: ResumeState,
        *,
        ledger: UploadLedger | None = None,
        progress_callback: Callable[[int, int], None] | None = None,
    ) -> UploadResult:
        result = self.upload(
            request,
            ledger=ledger,
            resume=state,
            progress_callback=progress_callback,
        )
        return result

    def abort_stale_session(self, state: ResumeState) -> bool:
        """Try to abort a Multipart session whose owning process is gone.

        Only the OSS session is aborted; committed 115 files are never touched.
        Returns True when an abort request was sent successfully.
        """
        if not state.upload_id or not state.pick_code:
            return False
        try:
            token = self.client.upload_get_token()
        except UpstreamError:
            return False
        try:
            init = self.client.upload_resume(
                file_size=max(0, int(state.file_size)),
                target_folder_id=state.parent_id or "0",
                file_sha1=state.file_sha1 or "0" * 40,
                pick_code=state.pick_code,
            )
        except (RemoteNotFoundError, UpstreamError):
            return False
        try:
            oss = self._oss_client(token, init.endpoint, init.bucket)
        except ValidationError:
            return False
        try:
            oss.abort_multipart(init.object_key or state.object_key, state.upload_id)
            return True
        except OssError:
            return False

    # --------------------------------------------------------------- handshake
    def _init_with_sign(self, request: UploadRequest) -> UploadInit:
        sign_key = ""
        sign_val = ""
        pick_code = ""
        for _ in range(4):
            started = time.monotonic()
            init = self.client.upload_init(
                file_name=request.file_name,
                file_size=request.size,
                target_folder_id=request.parent_id,
                file_sha1=request.sha1,
                prefix_sha1=request.prefix_sha1,
                pick_code=pick_code,
                topupload=request.topupload,
                sign_key=sign_key,
                sign_val=sign_val,
            )
            self._record_latency(time.monotonic() - started)
            pick_code = init.pick_code or pick_code
            challenged = bool(init.sign_key or init.sign_check) or init.code in {
                700,
                701,
                702,
            } or init.status in {6, 7, 8}
            if not challenged:
                return init
            if not init.sign_key or not init.sign_check:
                raise UploadVerificationError(
                    "115 requested signature authentication without "
                    f"sign_key/sign_check for file_name={request.file_name!r}, "
                    f"size={request.size}, pick_code={init.pick_code or '-'}"
                )
            sign_key = init.sign_key
            sign_val = self._sha1_range(request, init.sign_check)
        raise UploadVerificationError(
            "115 repeatedly requested signature authentication; refusing to loop "
            f"for file_name={request.file_name!r}, size={request.size}"
        )

    def _sha1_range(self, request: UploadRequest, sign_check: str) -> str:
        try:
            start_text, end_text = sign_check.split("-", 1)
            start, end = int(start_text), int(end_text)
        except (ValueError, AttributeError) as exc:
            raise UploadVerificationError(
                f"115 sign_check is malformed: {sign_check!r} "
                f"for file_name={request.file_name!r}, size={request.size}"
            ) from exc
        if start < 0 or end < start:
            raise UploadVerificationError(
                f"115 sign_check range is invalid: {sign_check!r} "
                f"for file_name={request.file_name!r}, size={request.size}"
            )
        length = end - start + 1
        digest = hashlib.sha1(usedforsecurity=False)
        read = 0
        for chunk in request.source.iter_range(start, start + length):
            digest.update(chunk)
            read += len(chunk)
        if read != length:
            raise UploadVerificationError(
                "115 sign_check range exceeds the object size: "
                f"range={sign_check!r}, file_name={request.file_name!r}, "
                f"size={request.size}"
            )
        return digest.hexdigest().upper()

    # ------------------------------------------------------------- transfer
    def _transfer(
        self,
        request: UploadRequest,
        init: UploadInit,
        ledger: UploadLedger,
        progress_callback: Callable[[int, int], None] | None,
    ) -> UploadResult:
        if not init.bucket or not init.object_key:
            error = UpstreamError(
                "115 upload scheduling response is missing bucket/object: "
                f"file_name={request.file_name!r}, size={request.size}, "
                f"pick_code={init.pick_code or '-'}, "
                f"bucket={init.bucket or '-'}, object={init.object_key or '-'}"
            )
            ledger.failed(request, error, uncertain=False)
            raise error
        # The scheduling response normally carries a bucket-bound endpoint.
        # Older/real responses can omit it; the upload token response is the
        # documented fallback endpoint.
        if not init.endpoint:
            token_hint = self._fresh_token()
            if not token_hint.endpoint:
                error = UpstreamError(
                    "115 upload scheduling response is missing endpoint: "
                    f"file_name={request.file_name!r}, size={request.size}, "
                    f"pick_code={init.pick_code or '-'}, "
                    f"bucket={init.bucket or '-'}, object={init.object_key or '-'}"
                )
                ledger.failed(request, error, uncertain=False)
                raise error
            init = replace(init, endpoint=token_hint.endpoint)
        with self._semaphore:
            try:
                token = self._fresh_token()
                self._apply_rate_limit(token)
                oss = self._oss_client(token, init.endpoint, init.bucket)
                progress = ProgressTracker(request.size)
                notify = _progress_adapter(progress, progress_callback)
                if not self.needs_multipart(request.size):
                    self._put_object(request, init, oss, progress, notify)
                    method = "put"
                else:
                    self._multipart(
                        request, init, oss, token, ledger, progress, notify
                    )
                    method = "multipart"
                result = self._verify(
                    request,
                    file_id=init.file_id,
                    pick_code=init.pick_code,
                    ledger=None,
                )
                ledger.verified(request, result)
                return UploadResult(
                    file_id=result.file_id,
                    pick_code=result.pick_code,
                    parent_id=result.parent_id,
                    file_name=result.file_name,
                    size=result.size,
                    sha1=result.sha1,
                    method=method,
                )
            except BaseException as exc:
                ledger.failed(request, exc, uncertain=_uncertain(exc))
                raise

    def _put_object(
        self,
        request: UploadRequest,
        init: UploadInit,
        oss: OssClient,
        progress: ProgressTracker,
        notify: Callable[[], None],
    ) -> None:
        def factory() -> Iterable[bytes]:
            return self._limited_chunks(request, 0, request.size)

        try:
            oss.put_object(
                init.object_key,
                factory,
                length=request.size,
                content_type=request.content_type,
                callback=self._callback_headers(init.callback),
                traffic_limit_bps=self._traffic_limit_bps(),
            )
        except RateLimitedError:
            raise
        except OssPermanentError as exc:
            if not _is_callback_failed(exc):
                raise
            # A 203 CallbackFailed means OSS already stored the object.  If 115
            # did register it despite the failed callback response, accept it.
            try:
                self._verify(request, file_id=init.file_id, pick_code=init.pick_code)
                progress.add(request.size)
                notify()
                return
            except RateLimitedError:
                raise
            except BaseException:
                raise UploadCallbackFailedError(
                    "115 OSS callback failed after PutObject; object is stored "
                    "but 115 did not register the file: "
                    f"file_name={request.file_name!r}, size={request.size}, "
                    f"object={init.object_key!r}, pick_code={init.pick_code or '-'}"
                ) from exc
        except (RemoteWriteUncertainError, OssTransientError, TransientUpstreamError) as exc:
            # The PutObject may have completed even though the response was
            # lost. Reconcile through 115 instead of blindly re-uploading.
            try:
                self._verify(request, file_id=init.file_id, pick_code=init.pick_code)
                return
            except RateLimitedError:
                raise
            except BaseException:
                raise RemoteWriteUncertainError(
                    "PutObject outcome is unknown; 115 did not show the file yet: "
                    f"file_name={request.file_name!r}, size={request.size}, "
                    f"object={init.object_key!r}, pick_code={init.pick_code or '-'}; "
                    f"last error: {type(exc).__name__}"
                ) from exc
        progress.add(request.size)
        notify()

    def _multipart(
        self,
        request: UploadRequest,
        init: UploadInit,
        oss: OssClient,
        token: UploadToken,
        ledger: UploadLedger,
        progress: ProgressTracker,
        notify: Callable[[], None],
    ) -> None:
        parts_plan = self.plan_parts(request.size)
        upload_id = ""
        uploaded: list[PartInfo] = []
        try:
            upload_id = self._oss_retry(
                lambda: oss.initiate_multipart(
                    init.object_key,
                    content_type=request.content_type,
                    callback=self._callback_headers(init.callback),
                )
            )
            ledger.multipart_started(request, init, upload_id)
            for part_number, offset, length in parts_plan:
                if self._clock() > token.expiration - 120:
                    token = self.client.upload_get_token(force=True)
                    self._apply_rate_limit(token)
                    oss = self._oss_client(token, init.endpoint, init.bucket)
                etag = self._upload_part(
                    request, oss, init.object_key, upload_id, part_number, offset, length
                )
                uploaded.append(PartInfo(part_number, etag, length))
                progress.add(length)
                notify()
            if self._clock() > token.expiration - 120:
                token = self.client.upload_get_token(force=True)
                oss = self._oss_client(token, init.endpoint, init.bucket)
            self._complete(
                request, oss, init, upload_id, uploaded, progress, notify
            )
        except (
            RemoteWriteUncertainError,
            UploadVerificationError,
            RateLimitedError,
            UploadCallbackFailedError,
        ):
            # Preserve a resumable session on throttling; in uncertain cases
            # Complete may already have succeeded, so do not abort either.
            raise
        except BaseException:
            # A failed Multipart session is safe to abort only when Complete
            # definitely did not succeed.
            if upload_id:
                try:
                    oss.abort_multipart(init.object_key, upload_id)
                except Exception:  # noqa: BLE001 - best-effort cleanup
                    logger.warning("failed to abort 115 Multipart session")
            raise

    def _upload_part(
        self,
        request: UploadRequest,
        oss: OssClient,
        object_key: str,
        upload_id: str,
        part_number: int,
        offset: int,
        length: int,
    ) -> str:
        def factory() -> Iterable[bytes]:
            return self._limited_chunks(request, offset, length)

        return self._oss_retry(
            lambda: oss.upload_part(
                object_key,
                upload_id,
                part_number,
                factory,
                length=length,
            )
        )

    def _complete(
        self,
        request: UploadRequest,
        oss: OssClient,
        init: UploadInit,
        upload_id: str,
        parts: Sequence[PartInfo],
        progress: ProgressTracker,
        notify: Callable[[], None],
    ) -> None:
        try:
            oss.complete_multipart(
                init.object_key,
                upload_id,
                parts,
                callback=self._callback_headers(init.callback),
                traffic_limit_bps=self._traffic_limit_bps(),
            )
        except RateLimitedError:
            raise
        except OssPermanentError as exc:
            if not _is_callback_failed(exc):
                raise
            # Complete may have assembled the object and only the callback
            # response failed.  Verify 115 before deciding to retry.
            try:
                self._verify(request, file_id=init.file_id, pick_code=init.pick_code)
                return
            except RateLimitedError:
                raise
            except BaseException:
                raise UploadCallbackFailedError(
                    "115 OSS callback failed after Multipart Complete; object is "
                    "stored but 115 did not register the file: "
                    f"file_name={request.file_name!r}, size={request.size}, "
                    f"object={init.object_key!r}, upload_id={upload_id!r}"
                ) from exc
        except (RemoteWriteUncertainError, OssTransientError, TransientUpstreamError) as exc:
            try:
                self._verify(request, file_id=init.file_id, pick_code=init.pick_code)
                return
            except RateLimitedError:
                raise
            except BaseException:
                raise RemoteWriteUncertainError(
                    "Multipart Complete outcome is unknown; refusing to retry blindly: "
                    f"file_name={request.file_name!r}, size={request.size}, "
                    f"object={init.object_key!r}, upload_id={upload_id!r}; "
                    f"last error: {type(exc).__name__}"
                ) from exc
        # Verification is performed by the caller after progress update.
        notify()

    def _limited_chunks(
        self, request: UploadRequest, offset: int, length: int
    ) -> Iterable[bytes]:
        limiter = self._rate_limiter
        for chunk in request.source.iter_range(offset, offset + length):
            if limiter is not None:
                limiter.acquire(len(chunk))
            yield chunk

    def _oss_client(
        self, token: UploadToken, endpoint: str, bucket: str
    ) -> OssClient:
        use_endpoint = endpoint or token.endpoint
        return OssClient(
            self.settings,
            OssCredentials(
                endpoint=use_endpoint,
                bucket=bucket,
                access_key_id=token.access_key_id,
                access_key_secret=token.access_key_secret,
                security_token=token.security_token,
                expiration=token.expiration,
            ),
            http=self._oss_http,
            sleep=self._sleep,
            scheduler=self._scheduler,
        )

    def _fresh_token(self) -> UploadToken:
        token = self.client.upload_get_token()
        if token.expiration - self._clock() < 120:
            token = self.client.upload_get_token(force=True)
        return token

    def _apply_rate_limit(self, token: UploadToken) -> None:
        rate = token.rate_bytes_per_second
        with self._rate_lock:
            if rate <= 0:
                return
            if self._rate_limiter is None or self._rate_limiter.rate != rate:
                self._rate_limiter = ByteRateLimiter(rate)

    def _traffic_limit_bps(self) -> int | None:
        limiter = self._rate_limiter
        if limiter is None or not limiter.rate:
            return None
        return limiter.rate * 8

    @staticmethod
    def _callback_headers(callback: CallbackData) -> Mapping[str, str]:
        return callback.as_headers()

    def _oss_retry(self, operation: Callable[[], Any]) -> Any:
        attempts = max(1, self.settings.max_retries + 1)
        last: BaseException | None = None
        for attempt in range(attempts):
            try:
                return operation()
            except RateLimitedError:
                raise
            except (
                OssTransientError,
                TransientUpstreamError,
                httpx.TransportError,
            ) as exc:
                last = exc
                if attempt + 1 >= attempts:
                    break
                self._sleep(
                    min(
                        self.settings.backoff_max_seconds,
                        self.settings.backoff_base_seconds * (2**attempt),
                    )
                )
        assert last is not None
        raise last

    # -------------------------------------------------------------- verify
    @staticmethod
    def _verification_details(
        request: UploadRequest,
        *,
        file_id: str = "",
        pick_code: str = "",
        attempts: int | None = None,
        entry: DriveEntry | None = None,
        last_error: BaseException | None = None,
    ) -> dict[str, Any]:
        details: dict[str, Any] = {
            "parent_id": request.parent_id,
            "file_name": request.file_name,
            "expected_size": request.size,
            "expected_sha1": request.sha1_upper,
            "pick_code": pick_code,
            "file_id": file_id,
        }
        if attempts is not None:
            details["attempts"] = attempts
        if entry is not None:
            details.update(
                {
                    "actual_file_id": entry.file_id,
                    "actual_parent_id": entry.parent_id,
                    "actual_name": entry.name,
                    "actual_size": entry.size,
                    "actual_sha1": entry.sha1,
                    "actual_is_folder": entry.is_folder,
                }
            )
        if last_error is not None:
            details["last_error"] = (
                f"{type(last_error).__name__}: {str(last_error)[:500]}"
            )
        return details

    def _verification_failure(
        self,
        request: UploadRequest,
        message: str,
        *,
        file_id: str = "",
        pick_code: str = "",
        attempts: int | None = None,
        entry: DriveEntry | None = None,
        last_error: BaseException | None = None,
    ) -> UploadVerificationError:
        return UploadVerificationError(
            message,
            details=self._verification_details(
                request,
                file_id=file_id,
                pick_code=pick_code,
                attempts=attempts,
                entry=entry,
                last_error=last_error,
            ),
        )

    def _verify(
        self,
        request: UploadRequest,
        *,
        file_id: str = "",
        pick_code: str = "",
        ledger: UploadLedger | None = None,
    ) -> UploadResult:
        attempts = max(1, self.settings.upload_visibility_attempts)
        last_error: BaseException | None = None
        for attempt in range(attempts):
            try:
                entry = self._lookup(request, file_id=file_id)
            except RateLimitedError as exc:
                # Verification follows a write that may already have committed.
                exc.details["write_unverified"] = True
                raise
            except RemoteNotFoundError as exc:
                last_error = exc
                entry = None
            except (TransientUpstreamError, RemoteWriteUncertainError) as exc:
                last_error = exc
                entry = None
            except UpstreamError:
                raise
            if entry is not None:
                if entry.is_folder:
                    raise self._verification_failure(
                        request,
                        "115 file info returned a folder for an uploaded file "
                        f"(file_id={entry.file_id}, name={entry.name!r})",
                        file_id=entry.file_id,
                        pick_code=pick_code,
                        entry=entry,
                    )
                if entry.name != request.file_name:
                    raise self._verification_failure(
                        request,
                        "uploaded file name mismatch: "
                        f"expected {request.file_name!r}, found {entry.name!r} "
                        f"(file_id={entry.file_id})",
                        file_id=entry.file_id,
                        pick_code=pick_code,
                        entry=entry,
                    )
                if entry.size != request.size:
                    raise self._verification_failure(
                        request,
                        "uploaded size mismatch: "
                        f"expected {request.size}, found {entry.size} "
                        f"(file_id={entry.file_id})",
                        file_id=entry.file_id,
                        pick_code=pick_code,
                        entry=entry,
                    )
                if entry.sha1.upper() != request.sha1_upper:
                    raise self._verification_failure(
                        request,
                        "uploaded ciphertext SHA1 mismatch: "
                        f"expected {request.sha1_upper}, found {entry.sha1.upper()} "
                        f"(file_id={entry.file_id})",
                        file_id=entry.file_id,
                        pick_code=pick_code,
                        entry=entry,
                    )
                if entry.parent_id and entry.parent_id != request.parent_id:
                    raise self._verification_failure(
                        request,
                        "uploaded file is in an unexpected parent folder: "
                        f"expected {request.parent_id}, found {entry.parent_id} "
                        f"(file_id={entry.file_id})",
                        file_id=entry.file_id,
                        pick_code=pick_code,
                        entry=entry,
                    )
                result = UploadResult(
                    file_id=entry.file_id,
                    pick_code=entry.pick_code or pick_code,
                    parent_id=request.parent_id,
                    file_name=request.file_name,
                    size=request.size,
                    sha1=request.sha1_upper,
                    method="verified",
                )
                return result
            self._sleep(
                max(0.05, self.settings.upload_visibility_delay_seconds)
                * (attempt + 1)
            )
        last = (
            f"{type(last_error).__name__}: {str(last_error)[:300]}"
            if last_error is not None
            else "no matching parent/name/size/SHA1 entry"
        )
        message = (
            f"uploaded object could not be verified in the 115 drive after "
            f"{attempts} attempt(s): parent={request.parent_id}, "
            f"name={request.file_name!r}, size={request.size}, "
            f"sha1={request.sha1_upper}, pick_code={pick_code or '-'}, "
            f"file_id={file_id or '-'}; last check: {last}"
        )
        raise self._verification_failure(
            request,
            message,
            file_id=file_id,
            pick_code=pick_code,
            attempts=attempts,
            last_error=last_error,
        ) from last_error

    def _lookup(self, request: UploadRequest, *, file_id: str) -> DriveEntry | None:
        if file_id:
            try:
                return self.client.folder_info(file_id)
            except RemoteNotFoundError:
                raise
        matches: list[DriveEntry] = []
        for entry in self.client.iter_folder(request.parent_id):
            if entry.name != request.file_name or entry.is_folder:
                continue
            if entry.size == request.size and entry.sha1.upper() == request.sha1_upper:
                matches.append(entry)
            elif entry.size == request.size or entry.sha1.upper() == request.sha1_upper:
                # A same-name entry with a conflicting identity is a hard
                # conflict, not a visibility delay.
                raise ConflictError(
                    f"115 contains a conflicting object named {request.file_name!r}"
                )
        if len(matches) > 1:
            raise ConflictError(
                f"multiple matching 115 objects named {request.file_name!r}; "
                "refusing to guess"
            )
        return matches[0] if matches else None

    # --------------------------------------------------------------- resume
    def _try_resume(
        self,
        request: UploadRequest,
        state: ResumeState,
        ledger: UploadLedger,
        progress_callback: Callable[[int, int], None] | None,
    ) -> UploadResult | None:
        if not state.pick_code or not state.upload_id:
            return None
        if not self.needs_multipart(request.size):
            return None
        try:
            resume = self.client.upload_resume(
                file_size=request.size,
                target_folder_id=request.parent_id,
                file_sha1=request.sha1,
                pick_code=state.pick_code,
            )
        except RateLimitedError:
            raise
        except (RemoteNotFoundError, UpstreamError) as exc:
            logger.info("115 upload resume is unavailable (%s); starting fresh", type(exc).__name__)
            return None
        if not resume.bucket or not resume.object_key or not resume.endpoint:
            return None
        if state.bucket and state.bucket != resume.bucket:
            return None
        if state.object_key and state.object_key != resume.object_key:
            return None
        with self._semaphore:
            token = self._fresh_token()
            self._apply_rate_limit(token)
            oss = self._oss_client(token, resume.endpoint, resume.bucket)
            try:
                existing = oss.list_parts(resume.object_key, state.upload_id)
            except OssError:
                return None
            planned = self.plan_parts(request.size)
            compatible = all(
                existing.get(number) is None or existing[number].size == length
                for number, _offset, length in planned
            )
            if not compatible:
                with contextlib.suppress(OssError):
                    oss.abort_multipart(resume.object_key, state.upload_id)
                return None
            progress = ProgressTracker(request.size)
            notify = _progress_adapter(progress, progress_callback)
            uploaded: list[PartInfo] = []
            for number, offset, length in planned:
                part = existing.get(number)
                if part is not None and part.size == length:
                    progress.add(length)
                    notify()
                    uploaded.append(part)
                    continue
                etag = self._upload_part(
                    request, oss, resume.object_key, state.upload_id, number, offset, length
                )
                uploaded.append(PartInfo(number, etag, length))
                progress.add(length)
                notify()
            try:
                self._complete(
                    request,
                    oss,
                    _resume_as_init(resume),
                    state.upload_id,
                    uploaded,
                    progress,
                    notify,
                )
                result = self._verify(
                    request, file_id="", pick_code=resume.pick_code
                )
            except BaseException as exc:
                ledger.failed(request, exc, uncertain=_uncertain(exc))
                raise
            ledger.verified(request, result)
            return UploadResult(
                file_id=result.file_id,
                pick_code=result.pick_code,
                parent_id=result.parent_id,
                file_name=result.file_name,
                size=result.size,
                sha1=result.sha1,
                method="resumed",
            )


def _progress_adapter(
    tracker: ProgressTracker,
    callback: Callable[[int, int], None] | None,
) -> Callable[[], None]:
    def notify() -> None:
        if callback is not None:
            snapshot = tracker.snapshot()
            callback(snapshot.done, snapshot.total or 0)

    return notify


def _uncertain(error: BaseException) -> bool:
    if isinstance(error, RateLimitedError):
        return error.details.get("write_unverified") is True
    return isinstance(
        error,
        (
            RemoteWriteUncertainError,
            UploadVerificationError,
            OssTransientError,
            UploadCallbackFailedError,
        ),
    )


def _is_callback_failed(error: BaseException) -> bool:
    return isinstance(error, OssError) and str(error.upstream_code) == "CallbackFailed"


def _resume_as_init(resume: Any) -> UploadInit:
    return UploadInit(
        status=1,
        code=0,
        pick_code=resume.pick_code,
        target=resume.target,
        bucket=resume.bucket,
        object_key=resume.object_key,
        endpoint=resume.endpoint,
        callback=resume.callback,
        sign_key="",
        sign_check="",
        file_id="",
        raw=resume.raw,
    )
