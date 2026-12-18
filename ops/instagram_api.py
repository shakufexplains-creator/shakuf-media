"""Instagram API client: publish a Reel, read Reel insights, refresh the token.

Usage:
    python scripts/instagram_api.py publish (--video-url URL | --video-file PATH) --caption-file PATH
        [--cover-url URL] [--thumb-offset MS] [--out publish.json]
    python scripts/instagram_api.py stage (--video-file PATH | --video-url URL) --caption-file PATH
        [--thumb-offset MS] [--out stage.json]
    python scripts/instagram_api.py publish-container CONTAINER_ID [--out publish.json]
    python scripts/instagram_api.py insights MEDIA_ID [--out file.json]
    python scripts/instagram_api.py stage-carousel (--image-url URL | --video-url URL)... --caption-file PATH
        [--out stage-carousel.json]
    python scripts/instagram_api.py stage-story (--image-url URL | --video-url URL) [--out stage-story.json]
    python scripts/instagram_api.py comments --media-id ID [--out file.json]
    python scripts/instagram_api.py reply --comment-id ID --message-file PATH
    python scripts/instagram_api.py quota
    python scripts/instagram_api.py refresh-token

Carousels and stories are staged only; publish a staged carousel with publish-container.
Credentials come only from the user environment: IG_ACCESS_TOKEN and IG_USER_ID.
IG_API_HOST (facebook | instagram) is optional; unset, an EAA token uses facebook and
any other token uses instagram. Local-file publishing needs the facebook host.
Tokens are never accepted as arguments, printed or logged. Standard library only.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

API_VERSION = "v23.0"
FACEBOOK_HOST = "https://graph.facebook.com"
INSTAGRAM_HOST = "https://graph.instagram.com"
RUPLOAD_HOST = "https://rupload.facebook.com"
# Bytes per resumable upload POST; override per call with chunk_size. Measured 2026-11-27: files above
# ~8 MB fail with ProcessingFailedError when sent as one POST or in 8 MB chunks; 2 MB chunks pass.
UPLOAD_CHUNK_BYTES = 2 * 1024 * 1024
UPLOAD_MAX_RETRIES = 3  # retries per chunk, only when Meta says debug_info.retriable is true
TOKEN_ENV = "IG_ACCESS_TOKEN"
USER_ENV = "IG_USER_ID"
HOST_ENV = "IG_API_HOST"
HOST_CHOICES = ("facebook", "instagram")

INSIGHT_METRICS = (
    "views",
    "reach",
    "ig_reels_avg_watch_time",
    "ig_reels_video_view_total_time",
    "likes",
    "comments",
    "shares",
    "saved",
    "reels_skip_rate",
)

STATUS_FINISHED = "FINISHED"
STATUS_FAILED = ("ERROR", "EXPIRED")
STATUS_PUBLISHED = "PUBLISHED"

DEFAULT_QUOTA_TOTAL = 50  # conservative fallback if the API omits config.quota_total
MAX_RETRIES = 3
BACKOFF_SECONDS = 2.0
REQUEST_TIMEOUT = 60
TRANSIENT_CODES = (2, 4)
SECONDS_PER_DAY = 86400

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_MISSING_INPUT = 2


class MetaError(Exception):
    """Base class for every error this module raises."""


class MissingCredentialError(MetaError):
    """IG_ACCESS_TOKEN or IG_USER_ID is not set in the environment."""


class MetaApiError(MetaError):
    """Meta answered with an error (or a container failed)."""

    def __init__(self, message, code=None, subcode=None, status=None, error_type=None):
        super().__init__(message)
        self.message = message
        self.code = code
        self.subcode = subcode
        self.status = status
        self.error_type = error_type


class MetaTimeoutError(MetaError):
    """A media container did not finish within the polling timeout."""


class QuotaExceededError(MetaError):
    """The 24 h publishing quota is used up; nothing was posted."""


def resolve_host(token: str, requested: str = "") -> str:
    """Return 'facebook' or 'instagram'.

    An explicit IG_API_HOST wins. When unset, tokens starting with EAA (Facebook login)
    use facebook and every other token uses instagram. The error text never echoes the
    requested value, so a token pasted into IG_API_HOST cannot leak.
    """
    choice = (requested or "").strip().lower()
    if choice:
        if choice not in HOST_CHOICES:
            raise ValueError(f"{HOST_ENV} must be 'facebook' or 'instagram'")
        return choice
    return "facebook" if token.startswith("EAA") else "instagram"


@dataclass
class Client:
    """Credentials plus the host choice and the injectable HTTP opener and sleep function.

    `opener` is called as opener(request, timeout=...) and must return an object
    with read(); it defaults to urllib.request.urlopen. `sleep` defaults to time.sleep.
    The token is hidden from repr() so it cannot leak through a printed client.
    """

    token: str = field(repr=False)
    user_id: str = ""
    host: str | None = None
    opener: Callable[..., Any] | None = None
    sleep: Callable[[float], None] | None = None

    def __post_init__(self) -> None:
        if self.host is None:
            self.host = resolve_host(self.token, "")

    @classmethod
    def from_env(cls, require_user: bool = True) -> "Client":
        """Build a client from IG_ACCESS_TOKEN, IG_USER_ID and IG_API_HOST.

        Names the missing variables in the error. Never echoes a value.
        """
        token = os.environ.get(TOKEN_ENV, "").strip()
        user_id = os.environ.get(USER_ENV, "").strip()
        missing = []
        if not token:
            missing.append(TOKEN_ENV)
        if require_user and not user_id:
            missing.append(USER_ENV)
        if missing:
            raise MissingCredentialError(
                "missing environment variable(s): " + ", ".join(missing)
                + ". Set them in your user environment (setx NAME value) and open a new shell."
            )
        host = resolve_host(token, os.environ.get(HOST_ENV, ""))
        return cls(token=token, user_id=user_id, host=host)

    @property
    def base_url(self) -> str:
        return FACEBOOK_HOST if self.host == "facebook" else INSTAGRAM_HOST

    def graph_url(self, path: str) -> str:
        return f"{self.base_url}/{API_VERSION}/{path}"

    def redact(self, text: str) -> str:
        """Replace the token in any text that might be shown to the user."""
        if self.token:
            return text.replace(self.token, "[REDACTED]")
        return text


def _build_request(method: str, url: str, params: dict) -> urllib.request.Request:
    """GET puts params in the query string; POST sends them as a form body (keeps the token out of URLs)."""
    body = urllib.parse.urlencode(params)
    if method == "GET":
        return urllib.request.Request(f"{url}?{body}", method="GET")
    return urllib.request.Request(
        url,
        data=body.encode("ascii"),
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )


def _error_from_response(client: Client, status: int, raw: bytes) -> MetaApiError:
    """Turn an error body {"error": {...}} into a MetaApiError with the token redacted."""
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    err = payload.get("error") if isinstance(payload, dict) else None
    if not isinstance(err, dict):
        return MetaApiError(f"HTTP {status} from Meta with no error details", status=status)
    code = err.get("code")
    subcode = err.get("error_subcode")
    message = str(err.get("message") or "unknown error")
    detail = f"code {code}"
    if subcode:
        detail += f", subcode {subcode}"
    text = f"{message} [{detail}, HTTP {status}]"
    return MetaApiError(
        client.redact(text),
        code=code,
        subcode=subcode,
        status=status,
        error_type=err.get("type"),
    )


def _open_json(client: Client, request: urllib.request.Request) -> Any:
    """Send one request and return the decoded JSON body. Raises MetaApiError on error bodies."""
    opener = client.opener or urllib.request.urlopen
    try:
        response = opener(request, timeout=REQUEST_TIMEOUT)
    except urllib.error.HTTPError as http_err:
        raise _error_from_response(client, http_err.code, http_err.read()) from None
    except urllib.error.URLError as net_err:
        raise MetaError(client.redact(f"network error talking to Meta: {net_err.reason}")) from None
    try:
        raw = response.read()
    finally:
        close = getattr(response, "close", None)
        if close is not None:
            close()
    try:
        payload = json.loads(raw)
    except ValueError:
        raise MetaApiError("Meta returned a non-JSON response") from None
    if isinstance(payload, dict) and "error" in payload:
        raise _error_from_response(client, 200, raw)
    return payload


def _request(client: Client, method: str, url: str, params: dict, retry: bool = True) -> Any:
    """Call Meta with the token added. Retries transient errors (HTTP 5xx, code 2 or 4) with backoff.

    Pass retry=False for non-idempotent calls (media_publish) that must not be repeated blindly.
    """
    sleep = client.sleep or time.sleep
    all_params = {**params, "access_token": client.token}
    attempt = 0
    while True:
        try:
            return _open_json(client, _build_request(method, url, all_params))
        except MetaApiError as err:
            transient = (err.status or 0) >= 500 or err.code in TRANSIENT_CODES
            if not retry or not transient or attempt >= MAX_RETRIES:
                raise
            attempt += 1
            sleep(BACKOFF_SECONDS * 2 ** (attempt - 1))


def publishing_quota(client: Client | None = None) -> dict:
    """Return {"quota_usage", "quota_total", "quota_duration"} for the last 24 h of API posts."""
    if client is None:
        client = Client.from_env()
    payload = _request(
        client,
        "GET",
        client.graph_url(f"{client.user_id}/content_publishing_limit"),
        {"fields": "quota_usage,config"},
    )
    data = payload.get("data") or []
    if not data:
        raise MetaApiError("content_publishing_limit returned no data")
    item = data[0]
    config = item.get("config") or {}
    return {
        "quota_usage": item.get("quota_usage"),
        "quota_total": config.get("quota_total"),
        "quota_duration": config.get("quota_duration"),
    }


def _ensure_quota(client: Client) -> None:
    """Refuse to publish when the 24 h quota is used up."""
    quota = publishing_quota(client)
    usage = int(quota.get("quota_usage") or 0)
    total = int(quota.get("quota_total") or DEFAULT_QUOTA_TOTAL)
    if usage >= total:
        raise QuotaExceededError(
            f"publishing quota used up: {usage} of {total} API posts in the last 24 h. "
            "Nothing was published; try again after the window resets."
        )


def wait_for_container(
    container_id: str,
    poll_every: float = 10,
    timeout: float = 600,
    client: Client | None = None,
) -> None:
    """Poll the container's status_code until FINISHED. Raises on ERROR/EXPIRED or timeout."""
    if client is None:
        client = Client.from_env()
    if poll_every <= 0:
        raise ValueError("poll_every must be greater than 0")
    sleep = client.sleep or time.sleep
    waited = 0.0
    while True:
        payload = _request(client, "GET", client.graph_url(container_id), {"fields": "status_code,status"})
        code = payload.get("status_code")
        if code == STATUS_FINISHED:
            return
        if code in STATUS_FAILED:
            status_text = payload.get("status") or "no status text"
            raise MetaApiError(client.redact(f"container {container_id} {code}: {status_text}"))
        if code == STATUS_PUBLISHED:
            raise MetaError(f"container {container_id} is already PUBLISHED; nothing to publish")
        if waited >= timeout:
            raise MetaTimeoutError(f"container {container_id} still {code} after {timeout:g} s")
        sleep(poll_every)
        waited += poll_every


def _container_status(client: Client, container_id: str) -> Any:
    payload = _request(client, "GET", client.graph_url(container_id), {"fields": "status_code"})
    return payload.get("status_code")


def _find_new_media(client: Client, started_at: datetime) -> dict | None:
    """Return the newest recent media whose timestamp is after started_at, or None."""
    payload = _request(
        client,
        "GET",
        client.graph_url(f"{client.user_id}/media"),
        {"fields": "id,permalink,timestamp", "limit": "5"},
    )
    newest: dict | None = None
    newest_ts: datetime | None = None
    for item in payload.get("data") or []:
        try:
            ts = datetime.strptime(str(item.get("timestamp")), "%Y-%m-%dT%H:%M:%S%z")
        except ValueError:
            continue
        if ts > started_at and (newest_ts is None or ts > newest_ts):
            newest, newest_ts = item, ts
    return newest


def _publish(client: Client, container_id: str) -> str:
    """Publish a FINISHED container without ever re-posting blindly.

    On any error from media_publish, look at the container first:
    PUBLISHED -> the post went through; find its id in the account's recent media.
    FINISHED  -> nothing was posted; retry (max MAX_RETRIES, with backoff).
    anything else -> raise.
    """
    started_at = datetime.now(timezone.utc)
    sleep = client.sleep or time.sleep
    url = client.graph_url(f"{client.user_id}/media_publish")
    attempt = 0
    while True:
        try:
            published = _request(client, "POST", url, {"creation_id": container_id}, retry=False)
        except MetaError as err:
            status = _container_status(client, container_id)
            if status == STATUS_PUBLISHED:
                found = _find_new_media(client, started_at)
                if found is None or not found.get("id"):
                    raise MetaApiError(
                        f"container {container_id} is PUBLISHED but media id unknown; "
                        "check the account before publishing again"
                    ) from None
                return str(found["id"])
            if status != STATUS_FINISHED or attempt >= MAX_RETRIES:
                raise err
            attempt += 1
            sleep(BACKOFF_SECONDS * 2 ** (attempt - 1))
            continue
        media_id = published.get("id")
        if not media_id:
            raise MetaApiError("media_publish returned no id")
        return str(media_id)


def _publish_container(client: Client, container_id: str, poll_every: float, timeout: float) -> dict:
    """Wait for FINISHED, publish safely, and read the permalink."""
    wait_for_container(container_id, poll_every=poll_every, timeout=timeout, client=client)
    media_id = _publish(client, container_id)
    info = _request(
        client,
        "GET",
        client.graph_url(media_id),
        {"fields": "permalink,timestamp,media_product_type"},
    )
    return {
        "media_id": media_id,
        "permalink": info.get("permalink"),
        "timestamp": info.get("timestamp"),
    }


def publish_reel(
    video_url: str,
    caption: str,
    cover_url: str | None = None,
    thumb_offset: int | None = None,
    share_to_feed: bool = True,
    poll_every: float = 10,
    timeout: float = 600,
    client: Client | None = None,
) -> dict:
    """Publish a Reel from a public video URL. Returns {"media_id", "permalink", "timestamp"}.

    Refuses before posting if the quota is used up.
    """
    if client is None:
        client = Client.from_env()
    if not video_url.startswith("https://"):
        raise ValueError("video_url must be a public https:// URL")
    if cover_url and thumb_offset is not None:
        raise ValueError("use cover_url or thumb_offset, not both")

    _ensure_quota(client)

    params: dict[str, str] = {
        "media_type": "REELS",
        "video_url": video_url,
        "caption": caption,
        "share_to_feed": "true" if share_to_feed else "false",
    }
    if cover_url:
        params["cover_url"] = cover_url
    if thumb_offset is not None:
        params["thumb_offset"] = str(int(thumb_offset))

    container = _request(client, "POST", client.graph_url(f"{client.user_id}/media"), params)
    container_id = container.get("id")
    if not container_id:
        raise MetaApiError("container creation returned no id")

    return _publish_container(client, str(container_id), poll_every, timeout)


def _parse_json_body(raw: bytes) -> dict:
    try:
        payload = json.loads(raw)
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _send_chunk(client: Client, url: str, chunk: bytes, offset: int, total: int) -> tuple[int, dict]:
    """POST one chunk to the upload uri. Returns (HTTP status, JSON body) and does not judge the status.

    Meta answers an accepted partial chunk with HTTP 206 and a JSON body, which urllib
    returns as a normal response, so the status code must be read here.
    """
    request = urllib.request.Request(
        url,
        data=chunk,
        method="POST",
        headers={
            "Authorization": f"OAuth {client.token}",
            "offset": str(offset),
            "file_size": str(total),
            "Content-Type": "application/octet-stream",
        },
    )
    opener = client.opener or urllib.request.urlopen
    try:
        response = opener(request, timeout=REQUEST_TIMEOUT)
    except urllib.error.HTTPError as http_err:
        return http_err.code, _parse_json_body(http_err.read())
    except urllib.error.URLError as net_err:
        raise MetaError(client.redact(f"network error talking to Meta: {net_err.reason}")) from None
    try:
        status = getattr(response, "status", None) or getattr(response, "code", None) or 200
        raw = response.read()
    finally:
        close = getattr(response, "close", None)
        if close is not None:
            close()
    return int(status), _parse_json_body(raw)


def _chunk_failure(client: Client, container_id: str, status: int, payload: dict, offset: int) -> MetaApiError:
    """Build the error for a chunk Meta refused. The token is redacted from the text."""
    err = payload.get("error") if isinstance(payload.get("error"), dict) else {}
    debug = payload.get("debug_info") if isinstance(payload.get("debug_info"), dict) else {}
    parts = [str(x) for x in (err.get("message"), debug.get("message"), debug.get("type")) if x]
    detail = "; ".join(parts) or "no details"
    text = f"upload to container {container_id} was not accepted (HTTP {status}, byte offset {offset}): {detail}"
    return MetaApiError(
        client.redact(text),
        code=err.get("code"),
        subcode=err.get("error_subcode"),
        status=status,
        error_type=err.get("type"),
    )


def _upload_video(
    client: Client,
    upload_uri: str,
    container_id: str,
    data: bytes,
    chunk_size: int | None = None,
) -> None:
    """Upload the file to the container's upload uri in chunks of UPLOAD_CHUNK_BYTES.

    Every chunk carries its byte offset and the total size. HTTP 206 means the chunk was
    accepted and more is expected. The last chunk must answer 200 with success true.
    A refused chunk is retried (same offset) only when debug_info.retriable is true.
    """
    size = chunk_size or UPLOAD_CHUNK_BYTES
    total = len(data)
    sleep = client.sleep or time.sleep
    offset = 0
    while offset < total:
        end = min(offset + size, total)
        last = end >= total
        chunk = data[offset:end]
        attempt = 0
        while True:
            status, payload = _send_chunk(client, upload_uri, chunk, offset, total)
            if status == 206 and not last:
                break  # accepted, continue with the next chunk
            if status == 200 and payload.get("success") is True:
                if last:
                    return
                raise MetaApiError(
                    f"upload to container {container_id} reported success at byte {end} of {total}, before the last chunk"
                )
            debug = payload.get("debug_info") if isinstance(payload.get("debug_info"), dict) else {}
            if status != 206 and debug.get("retriable") is True and attempt < UPLOAD_MAX_RETRIES:
                attempt += 1
                sleep(BACKOFF_SECONDS * 2 ** (attempt - 1))
                continue
            raise _chunk_failure(client, container_id, status, payload, offset)
        offset = end


def create_reel_container_from_file(
    path: str,
    caption: str,
    thumb_offset: int | None = None,
    client: Client | None = None,
    chunk_size: int | None = None,
) -> str:
    """Create a resumable Reel container and upload the local file into it in chunks. Does NOT publish.

    The upload goes to the uri Meta returns with the container, never to a built URL.
    Returns the container id. Facebook host only.
    """
    if client is None:
        client = Client.from_env()
    if client.host != "facebook":
        raise MetaError(
            f"local-file publishing needs the facebook host; set {HOST_ENV}=facebook "
            "or use a token that starts with EAA"
        )
    video = Path(path)
    if not video.is_file():
        raise ValueError(f"video file not found: {video}")
    data = video.read_bytes()
    if not data:
        raise ValueError(f"video file is empty: {video}")

    params: dict[str, str] = {
        "media_type": "REELS",
        "upload_type": "resumable",
        "caption": caption,
        "share_to_feed": "true",
    }
    if thumb_offset is not None:
        params["thumb_offset"] = str(int(thumb_offset))
    container = _request(client, "POST", client.graph_url(f"{client.user_id}/media"), params)
    container_id = container.get("id")
    if not container_id:
        raise MetaApiError("container creation returned no id")
    upload_uri = container.get("uri")
    if not upload_uri or not str(upload_uri).startswith(f"{RUPLOAD_HOST}/"):
        raise MetaApiError(f"container {container_id} returned no usable upload uri")

    _upload_video(client, str(upload_uri), str(container_id), data, chunk_size=chunk_size)
    return str(container_id)


def stage_reel_file(
    path: str,
    caption: str,
    thumb_offset: int | None = None,
    poll_every: float = 10,
    timeout: float = 600,
    client: Client | None = None,
) -> dict:
    """Create, upload and wait for FINISHED, but do not publish. Returns {"container_id", "status_code"}."""
    if client is None:
        client = Client.from_env()
    container_id = create_reel_container_from_file(path, caption, thumb_offset=thumb_offset, client=client)
    wait_for_container(container_id, poll_every=poll_every, timeout=timeout, client=client)
    return {"container_id": container_id, "status_code": STATUS_FINISHED}


def stage_reel_url(
    video_url: str,
    caption: str,
    thumb_offset: int | None = None,
    poll_every: float = 10,
    timeout: float = 600,
    client: Client | None = None,
) -> dict:
    """Create a Reel container from a public https video_url and wait for FINISHED. Does NOT publish.

    Returns {"container_id", "status_code"}. The URL must stay reachable until publish has read it.
    """
    if client is None:
        client = Client.from_env()
    if not video_url.startswith("https://"):
        raise ValueError("video_url must be a public https:// URL")
    params: dict[str, str] = {
        "media_type": "REELS",
        "video_url": video_url,
        "caption": caption,
        "share_to_feed": "true",
    }
    if thumb_offset is not None:
        params["thumb_offset"] = str(int(thumb_offset))
    container = _request(client, "POST", client.graph_url(f"{client.user_id}/media"), params)
    container_id = container.get("id")
    if not container_id:
        raise MetaApiError("container creation returned no id")
    wait_for_container(str(container_id), poll_every=poll_every, timeout=timeout, client=client)
    return {"container_id": str(container_id), "status_code": STATUS_FINISHED}


def publish_reel_file(
    path: str,
    caption: str,
    thumb_offset: int | None = None,
    poll_every: float = 10,
    timeout: float = 600,
    client: Client | None = None,
) -> dict:
    """Upload a local Reel file and publish it. Returns {"media_id", "permalink", "timestamp"}."""
    if client is None:
        client = Client.from_env()
    _ensure_quota(client)
    container_id = create_reel_container_from_file(path, caption, thumb_offset=thumb_offset, client=client)
    return _publish_container(client, container_id, poll_every, timeout)


def publish_container(
    container_id: str,
    poll_every: float = 10,
    timeout: float = 600,
    client: Client | None = None,
) -> dict:
    """Publish a container that was staged earlier. Returns {"media_id", "permalink", "timestamp"}."""
    if client is None:
        client = Client.from_env()
    _ensure_quota(client)
    return _publish_container(client, container_id, poll_every, timeout)


# ---------- carousels, stories and comments ----------

CAROUSEL_MIN_ITEMS = 2
CAROUSEL_MAX_ITEMS = 10  # the docs allow 20; the channel's brief caps it at 10
COMMENT_PAGE_SIZE = 50  # Meta returns at most 50 comments per query
MEDIA_PAGE_SIZE = 100
META_TIMESTAMP = "%Y-%m-%dT%H:%M:%S%z"
COMMENT_FIELDS = "id,text,timestamp,username,like_count,replies{id}"
RECENT_MEDIA_FIELDS = "id,caption,timestamp,permalink,media_type,comments_count"


def _require_https(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.startswith("https://"):
        raise ValueError(f"{label} must be a public https:// URL")
    return value


def _require_id(value: Any, label: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{label} is required")
    return text


def _parse_meta_timestamp(value: Any) -> datetime | None:
    try:
        return datetime.strptime(str(value), META_TIMESTAMP)
    except ValueError:
        return None


def _validate_carousel_items(items: Any) -> list[tuple[str, str]]:
    """Return [(kind, url)] in order. kind is 'image_url' or 'video_url'. Raises ValueError."""
    if not isinstance(items, (list, tuple)):
        raise ValueError("carousel items must be a list")
    if not CAROUSEL_MIN_ITEMS <= len(items) <= CAROUSEL_MAX_ITEMS:
        raise ValueError(
            f"a carousel needs {CAROUSEL_MIN_ITEMS} to {CAROUSEL_MAX_ITEMS} items, got {len(items)}"
        )
    checked: list[tuple[str, str]] = []
    for number, item in enumerate(items, 1):
        if not isinstance(item, dict):
            raise ValueError(f"carousel item {number} must be a dict with image_url or video_url")
        if set(item) - {"image_url", "video_url"}:
            raise ValueError(f"carousel item {number} may only have image_url or video_url")
        kinds = [k for k in ("image_url", "video_url") if item.get(k)]
        if len(kinds) != 1:
            raise ValueError(f"carousel item {number} needs exactly one of image_url or video_url")
        kind = kinds[0]
        checked.append((kind, _require_https(item[kind], f"carousel item {number} {kind}")))
    return checked


def stage_carousel(
    items: list[dict],
    caption: str,
    poll_every: float = 10,
    timeout: float = 600,
    client: Client | None = None,
) -> dict:
    """Create the child containers, then the CAROUSEL container, and wait for FINISHED. Does NOT publish.

    items: [{"image_url": https URL} or {"video_url": https URL}], 2 to 10 of them, in post order.
    Order: every child is created first (in item order), then each video child is waited for,
    then the CAROUSEL parent is created with children=<ids in item order>, then the parent is waited for.
    Returns {"container_id", "status_code"}. Publish it later with publish_container.
    """
    checked = _validate_carousel_items(items)
    if not isinstance(caption, str):
        raise ValueError("caption must be text")
    if client is None:
        client = Client.from_env()

    media_url = client.graph_url(f"{client.user_id}/media")
    children: list[tuple[str, str]] = []  # (child id, kind)
    for kind, url in checked:
        params: dict[str, str] = {"is_carousel_item": "true", kind: url}
        if kind == "video_url":
            params["media_type"] = "VIDEO"
        child = _request(client, "POST", media_url, params)
        child_id = child.get("id")
        if not child_id:
            raise MetaApiError("carousel item container creation returned no id")
        children.append((str(child_id), kind))

    for child_id, kind in children:
        if kind == "video_url":
            wait_for_container(child_id, poll_every=poll_every, timeout=timeout, client=client)

    parent = _request(
        client,
        "POST",
        media_url,
        {
            "media_type": "CAROUSEL",
            "caption": caption,
            "children": ",".join(child_id for child_id, _ in children),
        },
    )
    parent_id = parent.get("id")
    if not parent_id:
        raise MetaApiError("carousel container creation returned no id")
    wait_for_container(str(parent_id), poll_every=poll_every, timeout=timeout, client=client)
    return {"container_id": str(parent_id), "status_code": STATUS_FINISHED}


def stage_story(
    image_url: str | None = None,
    video_url: str | None = None,
    poll_every: float = 10,
    timeout: float = 600,
    client: Client | None = None,
) -> dict:
    """Create a STORIES container from one public https URL and wait for FINISHED. Does NOT publish.

    Exactly one of image_url or video_url. Returns {"container_id", "status_code"}.
    Stories expire 24 h after publishing (Meta docs, ig-user/media, "Story Limitations").
    """
    if bool(image_url) == bool(video_url):
        raise ValueError("give exactly one of image_url or video_url")
    kind, url = ("image_url", image_url) if image_url else ("video_url", video_url)
    _require_https(url, kind)
    if client is None:
        client = Client.from_env()
    params = {"media_type": "STORIES", kind: url}
    container = _request(client, "POST", client.graph_url(f"{client.user_id}/media"), params)
    container_id = container.get("id")
    if not container_id:
        raise MetaApiError("story container creation returned no id")
    wait_for_container(str(container_id), poll_every=poll_every, timeout=timeout, client=client)
    return {"container_id": str(container_id), "status_code": STATUS_FINISHED}


def _iter_pages(client: Client, url: str, params: dict, limit: int | None = None):
    """Yield items from a Graph edge, following paging.cursors.after until there is no next page.

    Stops at `limit` items and never requests a page after that. A repeated cursor stops the loop.
    """
    seen = 0
    after: str | None = None
    while True:
        query = dict(params)
        if after:
            query["after"] = after
        payload = _request(client, "GET", url, query)
        for item in payload.get("data") or []:
            if limit is not None and seen >= limit:
                return
            yield item
            seen += 1
        if limit is not None and seen >= limit:
            return
        paging = payload.get("paging") or {}
        cursor = (paging.get("cursors") or {}).get("after")
        if not paging.get("next") or not cursor or cursor == after:
            return
        after = str(cursor)


def list_comments(
    media_id: str,
    since: datetime | None = None,
    client: Client | None = None,
) -> list[dict]:
    """Return top-level comments on a media object, newest first, following every page.

    Each item: {"id", "text", "timestamp", "username", "like_count", "replies_count"}.
    replies_count counts the replies Meta returned in the comment's replies field (first page only).
    since: a timezone-aware datetime. Meta cannot filter by time, so this stops at the first older
    comment (Meta lists newest first).
    """
    media_id = _require_id(media_id, "media_id")
    if since is not None and since.tzinfo is None:
        raise ValueError("since must be a timezone-aware datetime")
    if client is None:
        client = Client.from_env()
    url = client.graph_url(f"{media_id}/comments")
    params = {"fields": COMMENT_FIELDS, "limit": str(COMMENT_PAGE_SIZE)}
    out: list[dict] = []
    for raw in _iter_pages(client, url, params):
        if since is not None:
            ts = _parse_meta_timestamp(raw.get("timestamp"))
            if ts is not None and ts < since:
                break
        replies = raw.get("replies") if isinstance(raw.get("replies"), dict) else {}
        out.append({
            "id": raw.get("id"),
            "text": raw.get("text"),
            "timestamp": raw.get("timestamp"),
            "username": raw.get("username"),
            "like_count": raw.get("like_count"),
            "replies_count": len(replies.get("data") or []),
        })
    return out


def reply_to_comment(comment_id: str, message: str, client: Client | None = None) -> str:
    """Reply to a top-level comment. Returns the new comment id. Never retried (a retry could post twice)."""
    comment_id = _require_id(comment_id, "comment_id")
    if not isinstance(message, str) or not message.strip():
        raise ValueError("reply message is empty")
    if client is None:
        client = Client.from_env()
    payload = _request(
        client,
        "POST",
        client.graph_url(f"{comment_id}/replies"),
        {"message": message},
        retry=False,
    )
    reply_id = payload.get("id")
    if not reply_id:
        raise MetaApiError("reply returned no id")
    return str(reply_id)


def hide_comment(comment_id: str, hide: bool = True, client: Client | None = None) -> dict:
    """Hide (or unhide) a comment on one of the account's posts. Returns {"comment_id", "hidden"}."""
    comment_id = _require_id(comment_id, "comment_id")
    if client is None:
        client = Client.from_env()
    payload = _request(
        client,
        "POST",
        client.graph_url(comment_id),
        {"hide": "true" if hide else "false"},
    )
    if payload.get("success") is False:
        raise MetaApiError(f"Meta did not confirm the change to comment {comment_id}")
    return {"comment_id": comment_id, "hidden": bool(hide)}


def list_recent_media(limit: int = 25, client: Client | None = None) -> list[dict]:
    """Return up to `limit` of the account's newest media, following pages.

    Each item: {"id", "caption", "timestamp", "permalink", "media_type", "comments_count"}.
    """
    if not isinstance(limit, int) or limit < 1:
        raise ValueError("limit must be a whole number of 1 or more")
    if client is None:
        client = Client.from_env()
    url = client.graph_url(f"{client.user_id}/media")
    params = {"fields": RECENT_MEDIA_FIELDS, "limit": str(min(limit, MEDIA_PAGE_SIZE))}
    return [
        {
            "id": raw.get("id"),
            "caption": raw.get("caption"),
            "timestamp": raw.get("timestamp"),
            "permalink": raw.get("permalink"),
            "media_type": raw.get("media_type"),
            "comments_count": raw.get("comments_count"),
        }
        for raw in _iter_pages(client, url, params, limit=limit)
    ]


def _parse_insights(payload: dict) -> dict:
    """Map metric name to value. Accepts "values" and "total_value" shapes; empty data gives no entry."""
    out: dict[str, Any] = {}
    for item in payload.get("data") or []:
        name = item.get("name")
        if not name:
            continue
        value = None
        values = item.get("values")
        total = item.get("total_value")
        if values:
            value = values[0].get("value")
        elif total:
            value = total.get("value")
        out[name] = value
    return out


def _fetch_insights(client: Client, media_id: str, metrics: list[str]) -> dict:
    payload = _request(
        client,
        "GET",
        client.graph_url(f"{media_id}/insights"),
        {"metric": ",".join(metrics)},
    )
    return _parse_insights(payload)


def get_reel_insights(media_id: str, client: Client | None = None) -> dict:
    """Return {metric: value-or-None} for INSIGHT_METRICS.

    Metrics Meta rejects (error code 100) are dropped from the request and reported as None.
    """
    if client is None:
        client = Client.from_env()
    result: dict[str, Any] = {m: None for m in INSIGHT_METRICS}
    remaining = list(INSIGHT_METRICS)
    while remaining:
        try:
            parsed = _fetch_insights(client, media_id, remaining)
        except MetaApiError as err:
            if err.code != 100:
                raise
            rejected = [m for m in remaining if re.search(rf"\b{re.escape(m)}\b", err.message)]
            if rejected:
                remaining = [m for m in remaining if m not in rejected]
                continue
            # The error does not say which metric is wrong: ask for each one alone.
            for metric in remaining:
                try:
                    single = _fetch_insights(client, media_id, [metric])
                except MetaApiError as single_err:
                    if single_err.code != 100:
                        raise
                    continue
                result.update({k: v for k, v in single.items() if k in result})
            return result
        result.update({k: v for k, v in parsed.items() if k in result})
        return result
    return result


def refresh_token(client: Client | None = None) -> dict:
    """Exchange the current long-lived Instagram token for a new one (instagram host only).

    Returns {"access_token", "token_type", "expires_in"}. The caller must store the token.
    """
    if client is None:
        client = Client.from_env(require_user=False)
    payload = _request(
        client,
        "GET",
        f"{INSTAGRAM_HOST}/refresh_access_token",
        {"grant_type": "ig_refresh_token"},
    )
    new_token = payload.get("access_token")
    if not new_token:
        raise MetaApiError("refresh_access_token returned no access_token")
    return {
        "access_token": new_token,
        "token_type": payload.get("token_type"),
        "expires_in": int(payload.get("expires_in") or 0),
    }


def persist_user_env(name: str, value: str) -> None:
    """Store a value in the Windows user environment with setx. Never echoes the value."""
    proc = subprocess.run(["setx", name, value], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise MetaError(f"setx failed for {name} (exit {proc.returncode}); the new token was NOT stored")


def _force_utf8_stdout() -> None:
    reconfigure = getattr(sys.stdout, "reconfigure", None)
    if reconfigure is not None:
        try:
            reconfigure(encoding="utf-8")
        except (ValueError, OSError):
            pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Instagram API client: publish Reels, read insights, refresh the token. "
        "Credentials come from IG_ACCESS_TOKEN and IG_USER_ID."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    pub = sub.add_parser("publish", help="publish a Reel from a public URL or a local file")
    source = pub.add_mutually_exclusive_group(required=True)
    source.add_argument("--video-url", help="public https URL of the mp4")
    source.add_argument("--video-file", help="local mp4 to upload (facebook host only)")
    pub.add_argument("--caption-file", required=True, help="UTF-8 text file with the caption")
    pub.add_argument("--cover-url", help="public URL of a JPEG cover (URL route only)")
    pub.add_argument("--thumb-offset", type=int, help="cover frame in ms (file route)")
    pub.add_argument("--out", default="publish.json", help="where to write the result (default: publish.json)")

    stage = sub.add_parser("stage", help="stage a Reel (from a public URL or a local file) and wait for FINISHED, without publishing")
    stage_source = stage.add_mutually_exclusive_group(required=True)
    stage_source.add_argument("--video-url", help="public https URL of the mp4 (URL route)")
    stage_source.add_argument("--video-file", help="local mp4 to upload (facebook host only)")
    stage.add_argument("--caption-file", required=True, help="UTF-8 text file with the caption")
    stage.add_argument("--thumb-offset", type=int, help="cover frame in ms")
    stage.add_argument("--out", default="stage.json", help="where to write the container id (default: stage.json)")

    pubc = sub.add_parser("publish-container", help="publish a container staged earlier")
    pubc.add_argument("container_id", help="container id printed by stage")
    pubc.add_argument("--out", default="publish.json", help="where to write the result (default: publish.json)")

    ins = sub.add_parser("insights", help="print or save the insights of a published Reel")
    ins.add_argument("media_id", help="media id returned by publish")
    ins.add_argument("--out", help="write JSON here instead of printing it")

    carousel = sub.add_parser("stage-carousel", help="stage a carousel (2-10 images/videos, in the order given), without publishing")
    carousel.add_argument("--image-url", action=_OrderedItemAction, kind="image_url", dest="items", metavar="URL",
                          help="public https URL of a JPEG; repeat in post order")
    carousel.add_argument("--video-url", action=_OrderedItemAction, kind="video_url", dest="items", metavar="URL",
                          help="public https URL of an mp4; repeat in post order")
    carousel.add_argument("--caption-file", required=True, help="UTF-8 text file with the caption")
    carousel.add_argument("--out", default="stage-carousel.json", help="where to write the container id (default: stage-carousel.json)")

    story = sub.add_parser("stage-story", help="stage a story (one image or video URL), without publishing")
    story_source = story.add_mutually_exclusive_group(required=True)
    story_source.add_argument("--image-url", help="public https URL of a JPEG")
    story_source.add_argument("--video-url", help="public https URL of an mp4")
    story.add_argument("--out", default="stage-story.json", help="where to write the container id (default: stage-story.json)")

    comm = sub.add_parser("comments", help="list the top-level comments on one of the account's posts")
    comm.add_argument("--media-id", required=True, help="media id of the post")
    comm.add_argument("--out", help="write JSON here instead of printing it")

    rep = sub.add_parser("reply", help="reply to a comment on one of the account's posts")
    rep.add_argument("--comment-id", required=True, help="id of the comment to answer")
    rep.add_argument("--message-file", required=True, help="UTF-8 text file with the reply")

    sub.add_parser("quota", help="print the 24 h publishing quota")
    sub.add_parser("refresh-token", help="refresh the long-lived Instagram token and store it with setx")
    return parser


class _OrderedItemAction(argparse.Action):
    """Collect --image-url and --video-url into one list, keeping the order they were typed in."""

    def __init__(self, option_strings, dest, kind, **kwargs):
        self.kind = kind
        super().__init__(option_strings, dest, **kwargs)

    def __call__(self, parser, namespace, values, option_string=None):
        items = list(getattr(namespace, self.dest, None) or [])
        items.append({self.kind: values})
        setattr(namespace, self.dest, items)


def _read_caption(path: str) -> str | None:
    caption_path = Path(path)
    if not caption_path.is_file():
        return None
    return caption_path.read_text(encoding="utf-8").strip()


def cmd_publish(args: argparse.Namespace) -> int:
    if args.video_file and args.cover_url:
        raise ValueError("--cover-url only works with --video-url")
    caption = _read_caption(args.caption_file)
    if caption is None:
        print(f"error: caption file not found: {args.caption_file}", file=sys.stderr)
        return EXIT_MISSING_INPUT
    if args.video_file:
        if not Path(args.video_file).is_file():
            print(f"error: video file not found: {args.video_file}", file=sys.stderr)
            return EXIT_MISSING_INPUT
        result = publish_reel_file(args.video_file, caption, thumb_offset=args.thumb_offset)
        source = {"video_file": args.video_file}
    else:
        result = publish_reel(args.video_url, caption, cover_url=args.cover_url)
        source = {"video_url": args.video_url}
    record = {
        "media_id": result["media_id"],
        "permalink": result["permalink"],
        "timestamp": result["timestamp"],
        **source,
    }
    out = Path(args.out)
    out.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"published {record['media_id']}: {record['permalink']}")
    print(f"wrote {out}")
    return EXIT_OK


def cmd_stage(args: argparse.Namespace) -> int:
    caption = _read_caption(args.caption_file)
    if caption is None:
        print(f"error: caption file not found: {args.caption_file}", file=sys.stderr)
        return EXIT_MISSING_INPUT
    if args.video_file:
        if not Path(args.video_file).is_file():
            print(f"error: video file not found: {args.video_file}", file=sys.stderr)
            return EXIT_MISSING_INPUT
        result = stage_reel_file(args.video_file, caption, thumb_offset=args.thumb_offset)
    else:
        result = stage_reel_url(args.video_url, caption, thumb_offset=args.thumb_offset)
    out = Path(args.out)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"staged container {result['container_id']} (status {result['status_code']}); not published")
    print(f"wrote {out}")
    return EXIT_OK


def cmd_publish_container(args: argparse.Namespace) -> int:
    result = publish_container(args.container_id)
    record = {
        "media_id": result["media_id"],
        "permalink": result["permalink"],
        "timestamp": result["timestamp"],
        "container_id": args.container_id,
    }
    out = Path(args.out)
    out.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"published {record['media_id']}: {record['permalink']}")
    print(f"wrote {out}")
    return EXIT_OK


def cmd_insights(args: argparse.Namespace) -> int:
    metrics = get_reel_insights(args.media_id)
    record = {"media_id": args.media_id, "metrics": metrics}
    text = json.dumps(record, ensure_ascii=False, indent=2)
    if args.out:
        out = Path(args.out)
        out.write_text(text, encoding="utf-8")
        print(f"wrote {out}")
    else:
        print(text)
    return EXIT_OK


def cmd_quota(args: argparse.Namespace) -> int:
    print(json.dumps(publishing_quota(), ensure_ascii=False, indent=2))
    return EXIT_OK


def cmd_refresh_token(args: argparse.Namespace) -> int:
    client = Client.from_env(require_user=False)
    if client.host != "instagram":
        print("this token does not expire (facebook host); nothing to refresh")
        return EXIT_OK
    new = refresh_token(client)
    persist_user_env(TOKEN_ENV, new["access_token"])
    days = new["expires_in"] // SECONDS_PER_DAY
    print(f"refreshed, expires in {days} days")
    return EXIT_OK


def _write_stage_record(result: dict, out: Path, label: str) -> None:
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"staged {label} container {result['container_id']} (status {result['status_code']}); not published")
    print(f"wrote {out}")


def cmd_stage_carousel(args: argparse.Namespace) -> int:
    caption = _read_caption(args.caption_file)
    if caption is None:
        print(f"error: caption file not found: {args.caption_file}", file=sys.stderr)
        return EXIT_MISSING_INPUT
    result = stage_carousel(args.items or [], caption)
    _write_stage_record(result, Path(args.out), "carousel")
    return EXIT_OK


def cmd_stage_story(args: argparse.Namespace) -> int:
    result = stage_story(image_url=args.image_url, video_url=args.video_url)
    _write_stage_record(result, Path(args.out), "story")
    return EXIT_OK


def cmd_comments(args: argparse.Namespace) -> int:
    comments = list_comments(args.media_id)
    text = json.dumps({"media_id": args.media_id, "comments": comments}, ensure_ascii=False, indent=2)
    if args.out:
        out = Path(args.out)
        out.write_text(text, encoding="utf-8")
        print(f"wrote {out} ({len(comments)} comments)")
    else:
        print(text)
    return EXIT_OK


def cmd_reply(args: argparse.Namespace) -> int:
    message = _read_caption(args.message_file)
    if message is None:
        print(f"error: message file not found: {args.message_file}", file=sys.stderr)
        return EXIT_MISSING_INPUT
    reply_id = reply_to_comment(args.comment_id, message)
    print(f"replied to comment {args.comment_id}: new comment {reply_id}")
    return EXIT_OK


COMMANDS = {
    "publish": cmd_publish,
    "stage": cmd_stage,
    "publish-container": cmd_publish_container,
    "insights": cmd_insights,
    "quota": cmd_quota,
    "refresh-token": cmd_refresh_token,
    "stage-carousel": cmd_stage_carousel,
    "stage-story": cmd_stage_story,
    "comments": cmd_comments,
    "reply": cmd_reply,
}


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _force_utf8_stdout()
    try:
        return COMMANDS[args.command](args)
    except (MetaError, ValueError) as err:
        print(f"error: {err}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
