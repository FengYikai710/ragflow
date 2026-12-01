#!/usr/bin/env python3
"""
TAPD story/bug exporter.

Pulls stories (requirements) and bugs from a TAPD workspace into a local
folder as Markdown files, including comments and inline images:

    <output_dir>/
        bugs/                        <bug_id>_<title>.md
        stories/                     <story_id>_<name>.md
        images/                      inline images downloaded from TAPD
        .tapd_export_manifest.json   incremental export state

Notes:
- Incremental: entries whose TAPD "modified" time and file name are
  unchanged since the last run are skipped; use --force to re-export.
  New comments do not always bump the entry's "modified" time -- re-run
  with --force to capture them.
- All filters (--since/--until/--status/--exclude-status/--owner/
  --reporter) are applied client-side, mirroring the behavior of
  common/data_source/tapd_connector.py.
- Inline TAPD-hosted images (src starting with "/") are downloaded into
  images/ and rewritten to relative links; external URLs are untouched.
- --since/--until values are interpreted as Beijing time, the timezone
  TAPD stores its datetimes in.

API usage mirrors common/data_source/tapd_connector.py:
- GET /bugs, /stories           (paged, 200 per page)
- GET /bugs/count, /stories/count
- GET /comments                 (entry_type "bug|bug_remark" / "story|story_remark")
- GET /iterations               (id -> name map)
- GET /files/get_image          (image download URL)

Credentials: --api-user/--api-password or the TAPD_API_USER /
TAPD_API_PASSWORD environment variables.
"""

import argparse
import hashlib
import json
import logging
import os
import re
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    import requests
except ImportError:
    print("This script requires the 'requests' package: pip install requests", file=sys.stderr)
    sys.exit(1)

_TAPD_API_BASE = "https://api.tapd.cn"
_PAGE_SIZE = 200  # TAPD per-page maximum
_MAX_RETRIES = 3
_RETRY_BACKOFF = 2.0  # seconds, multiplied by the attempt number
_MANIFEST_FILENAME = ".tapd_export_manifest.json"

# Entry type constants (same values as common/data_source/tapd_connector.py)
ENTRY_TYPE_BUG = "bug"
ENTRY_TYPE_STORY = "story"

_ENTRY_TYPE_INFO = {
    ENTRY_TYPE_BUG: {
        "endpoint": "bugs",
        "key": "Bug",
        "folder": "bugs",
        "label": "缺陷ID",
        "comment_entry_type": "bug|bug_remark",
    },
    ENTRY_TYPE_STORY: {
        "endpoint": "stories",
        "key": "Story",
        "folder": "stories",
        "label": "需求ID",
        "comment_entry_type": "story|story_remark",
    },
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("tapd-export")


class TapdApiError(Exception):
    """TAPD API business error (response status != 1) or transport failure."""


class TapdClient:
    """Minimal TAPD REST client: basic auth, throttling, retries.

    Endpoint usage mirrors common/data_source/tapd_connector.py.
    """

    def __init__(self, username: str, password: str, workspace_id: str,
                 timeout: int = 60, throttle: float = 0.1, retries: int = _MAX_RETRIES):
        self.auth = (username, password)
        self.workspace_id = str(workspace_id)
        self.timeout = timeout
        self.throttle = throttle
        self.retries = retries
        self._last_request_at = 0.0

    def _throttle(self) -> None:
        """Sleep so consecutive requests stay at least ``throttle`` apart."""
        if self.throttle <= 0:
            return
        wait = self.throttle - (time.monotonic() - self._last_request_at)
        if wait > 0:
            time.sleep(wait)
        self._last_request_at = time.monotonic()

    def _get(self, path: str, params: dict | None = None, fail_soft: bool = False,
             use_throttle: bool = True) -> dict | None:
        """GET {_TAPD_API_BASE}/{path} with retries.

        Network errors, HTTP 429/5xx and malformed JSON are retried with
        backoff; other 4xx responses fail immediately (credentials or
        parameter problems never recover). ``fail_soft`` turns persistent
        failures into a None return instead of an exception.
        ``use_throttle=False`` skips request pacing (used by the parallel
        image fetcher, which self-limits through its worker count).
        """
        url = f"{_TAPD_API_BASE}/{path}"
        error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            if use_throttle:
                self._throttle()
            try:
                resp = requests.get(url, params=params, auth=self.auth, timeout=self.timeout)
                if 400 <= resp.status_code < 500 and resp.status_code != 429:
                    message = f"TAPD HTTP {resp.status_code} on {path}: {resp.text[:200]}"
                    if fail_soft:
                        # Expected condition on optional endpoints, e.g.
                        # files/get_image 422 "file not exists" for images
                        # deleted server-side; the caller degrades softly.
                        logger.warning("%s", message)
                        return None
                    raise TapdApiError(message)
                if resp.status_code >= 500 or resp.status_code == 429:
                    raise requests.HTTPError(f"HTTP {resp.status_code}")
                data = resp.json()
            except (requests.RequestException, ValueError) as e:
                error = e
                if attempt < self.retries:
                    wait = _RETRY_BACKOFF * attempt
                    logger.warning("TAPD request failed (%d/%d) %s, retrying in %.0fs: %s",
                                   attempt, self.retries, path, wait, e)
                    time.sleep(wait)
                    continue
                break
            if data.get("status") != 1:
                message = f"TAPD API error on {path}: {data.get('info', 'unknown')}"
                if fail_soft:
                    logger.warning("%s", message)
                    return None
                raise TapdApiError(message)
            return data
        message = f"TAPD request failed after {self.retries} attempts: {path}: {error}"
        if fail_soft:
            logger.warning("%s", message)
            return None
        raise TapdApiError(message)

    def fetch_entry_count(self, entry_type: str) -> int:
        """Total entry count for the workspace (also validates credentials)."""
        endpoint = _ENTRY_TYPE_INFO[entry_type]["endpoint"]
        data = self._get(f"{endpoint}/count", {"workspace_id": self.workspace_id})
        return (data.get("data") or {}).get("count", 0)

    def iter_entries(self, entry_type: str):
        """Yield raw entries ({"Bug": {...}} / {"Story": {...}}) page by page."""
        info = _ENTRY_TYPE_INFO[entry_type]
        page = 1
        while True:
            data = self._get(info["endpoint"], {
                "workspace_id": self.workspace_id,
                "page": page,
                "limit": _PAGE_SIZE,
            })
            entries = data.get("data") or []
            yield from entries
            if len(entries) < _PAGE_SIZE:
                break
            page += 1

    def fetch_all_comments(self, entry_id: str, entry_type: str) -> list[dict]:
        """All comments of one entry (fail-soft: persistent errors return
        whatever was collected so far)."""
        info = _ENTRY_TYPE_INFO[entry_type]
        comments: list[dict] = []
        page = 1
        while True:
            data = self._get("comments", {
                "workspace_id": self.workspace_id,
                "entry_id": entry_id,
                "entry_type": info["comment_entry_type"],
                "page": page,
                "limit": _PAGE_SIZE,
            }, fail_soft=True)
            if data is None:
                break
            items = data.get("data") or []
            for item in items:
                comment = item.get("Comment", {})
                if comment:
                    comments.append(comment)
            if len(items) < _PAGE_SIZE:
                break
            page += 1
        return comments

    def fetch_all_iterations(self) -> dict[str, str]:
        """Workspace iterations as an {id: name} map (fail-soft)."""
        names: dict[str, str] = {}
        page = 1
        while True:
            data = self._get("iterations", {
                "workspace_id": self.workspace_id,
                "fields": "id,name",
                "page": page,
                "limit": _PAGE_SIZE,
            }, fail_soft=True)
            if data is None:
                break
            items = data.get("data") or []
            for item in items:
                iteration = item.get("Iteration", {})
                iteration_id = str(iteration.get("id", "")).strip()
                name = iteration.get("name", "")
                if iteration_id and name:
                    names[iteration_id] = name
            if len(items) < _PAGE_SIZE:
                break
            page += 1
        return names

    def get_image_url(self, image_path: str, use_throttle: bool = True) -> str | None:
        """Signed download URL of a TAPD-hosted image (fail-soft)."""
        data = self._get("files/get_image", {
            "workspace_id": self.workspace_id,
            "image_path": image_path,
        }, fail_soft=True, use_throttle=use_throttle)
        if not data:
            return None
        try:
            return data["data"]["Attachment"]["download_url"]
        except (KeyError, TypeError):
            return None

    def download(self, url: str) -> bytes | None:
        """Download raw bytes (fail-soft, returns None on error).

        Not throttled: these are signed CDN URLs, not the TAPD API itself.
        """
        try:
            resp = requests.get(url, timeout=self.timeout)
            resp.raise_for_status()
            return resp.content
        except requests.RequestException as e:
            logger.warning("failed to download %s: %s", url, e)
            return None


class ImageExporter:
    """Saves TAPD inline images into <output_dir>/images.

    Markdown links are rewritten to relative local paths; external URLs
    (http/https/data) and disabled mode keep the original URL. File names
    are deterministic (original name + src hash) so re-runs reuse files
    already downloaded instead of fetching them again.

    Images referenced by an entry are downloaded concurrently by
    ``prefetch()`` (``workers`` threads); resolve() then only re-fetches
    serially whatever prefetch missed. Writes are atomic so an interrupted
    run never leaves a truncated image that a later run mistakes for a
    complete download.
    """

    def __init__(self, client: TapdClient, images_dir: Path, enabled: bool = True, workers: int = 4):
        self.client = client
        self.images_dir = Path(images_dir)
        self.enabled = enabled
        self.workers = max(1, workers)
        self.downloaded = 0
        self._counter_lock = threading.Lock()

    def prefetch(self, htmls: list[str]) -> None:
        """Concurrently download every TAPD-hosted image in ``htmls``."""
        if not self.enabled:
            return
        srcs = [s for s in _collect_image_srcs(htmls)
                if not (self.images_dir / _local_image_name(s)).is_file()]
        if not srcs:
            return
        self.images_dir.mkdir(parents=True, exist_ok=True)
        if self.workers == 1 or len(srcs) == 1:
            for src in srcs:
                self._safe_download(src)
            return
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            list(pool.map(self._safe_download, srcs))

    def _safe_download(self, src: str) -> None:
        """Worker entry point: one bad image must never kill the whole run."""
        try:
            self._download_image(src)
        except Exception as e:
            logger.warning("failed to download image %s: %s", src, e)

    def _download_image(self, src: str) -> None:
        """Fetch one image to its deterministic local path (fail-soft)."""
        target = self.images_dir / _local_image_name(src)
        if target.is_file():
            return
        download_url = self.client.get_image_url(src, use_throttle=False)
        if not download_url and "?" in src:
            # Some TAPD srcs carry a ?timestamp suffix the image API rejects
            # even though the file exists; retry with the bare path.
            download_url = self.client.get_image_url(src.split("?")[0], use_throttle=False)
        if not download_url:
            return
        content = self.client.download(download_url)
        if not content:
            return
        tmp = target.with_name(target.name + ".part")
        try:
            tmp.write_bytes(content)
            os.replace(tmp, target)
        except OSError as e:
            logger.warning("could not write image %s: %s", target, e)
            tmp.unlink(missing_ok=True)
            return
        with self._counter_lock:
            self.downloaded += 1

    def resolve(self, src: str, md_dir: Path) -> str:
        """Return the URL to embed in Markdown for image ``src``."""
        if not self.enabled or not src:
            return src
        if src.startswith(("http://", "https://", "data:")):
            return src
        self._download_image(src)  # no-op when prefetch() already got it
        target = self.images_dir / _local_image_name(src)
        if not target.is_file():
            return src
        return os.path.relpath(target, md_dir)


class EntryFilter:
    """Client-side entry filters; everything empty means "match all"."""

    def __init__(self, since: float | None = None, until: float | None = None,
                 statuses: set[str] | None = None, exclude_statuses: set[str] | None = None,
                 owners: set[str] | None = None, reporters: set[str] | None = None):
        self.since = since
        self.until = until
        self.statuses = statuses or set()
        self.exclude_statuses = exclude_statuses or set()
        self.owners = owners or set()
        self.reporters = reporters or set()

    def is_noop(self) -> bool:
        return not (self.since or self.until or self.statuses or self.exclude_statuses
                    or self.owners or self.reporters)

    def match(self, entry: dict) -> bool:
        """True when the entry passes every configured filter."""
        if self.since is not None or self.until is not None:
            modified = _parse_datetime(entry.get("modified") or entry.get("created"))
            ts = modified.timestamp()
            if self.since is not None and ts < self.since:
                return False
            if self.until is not None and ts > self.until:
                return False
        status = str(entry.get("status", "")).strip()
        if self.statuses and status not in self.statuses:
            return False
        if self.exclude_statuses and status in self.exclude_statuses:
            return False
        if self.owners:
            # TAPD owner can hold multiple users separated by ";".
            owners = {o.strip() for o in str(entry.get("owner", "")).split(";") if o.strip()}
            if not owners & self.owners:
                return False
        if self.reporters and str(entry.get("reporter", "")).strip() not in self.reporters:
            return False
        return True


def _parse_datetime(date_str: str | None) -> datetime:
    """Parse a TAPD datetime string into a timezone-aware UTC datetime.

    Ported from common/data_source/tapd_connector.py. TAPD stores Beijing
    time ("YYYY-MM-DD HH:MM:SS"); its UTC equivalent is 8 hours earlier.
    """
    if not date_str:
        return datetime.now(timezone.utc)
    try:
        dt = datetime.strptime(date_str, "%Y-%m-%d %H:%M:%S")
        return dt.replace(tzinfo=timezone.utc) - timedelta(hours=8)
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(date_str.replace(" ", "T"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        pass
    try:
        return datetime.fromtimestamp(int(date_str), tz=timezone.utc)
    except ValueError:
        pass
    return datetime.now(timezone.utc)


def _parse_beijing(value: str, arg_name: str) -> datetime:
    """Parse a user-supplied --since/--until value (Beijing time) to UTC."""
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(value, fmt)
            return dt.replace(tzinfo=timezone.utc) - timedelta(hours=8)
        except ValueError:
            continue
    raise SystemExit(f"error: invalid {arg_name} {value!r}, expected 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM:SS'")


def _split_csv(value: str | None) -> tuple[str, ...]:
    """Split a comma-separated CLI value into a cleaned tuple."""
    if not value:
        return ()
    return tuple(item.strip() for item in value.split(",") if item.strip())


def _parse_types(value: str) -> tuple[str, ...]:
    types = _split_csv(value) or (ENTRY_TYPE_BUG, ENTRY_TYPE_STORY)
    unknown = [t for t in types if t not in _ENTRY_TYPE_INFO]
    if unknown:
        raise SystemExit(f"error: unknown --types value(s): {', '.join(unknown)} (valid: bug, story)")
    return types


def _sanitize_filename(name: str, max_len: int = 80) -> str:
    """Make a filesystem-safe file-name fragment from a TAPD title."""
    name = re.sub(r'[\\/:*?"<>|\r\n\t]', " ", name)
    name = re.sub(r"\s+", " ", name).strip().strip(".")
    if len(name) > max_len:
        name = name[:max_len].rstrip()
    return name


def _local_image_name(src: str) -> str:
    """Deterministic local file name for a TAPD image src path."""
    basename = src.split("?")[0].rsplit("/", 1)[-1] or "image"
    stem, _, ext = basename.partition(".")
    stem = re.sub(r"[^\w\-]", "_", stem)[:40] or "image"
    ext = ext.lower()
    if not re.fullmatch(r"[a-z0-9]{1,5}", ext):
        ext = "png"
    digest = hashlib.md5(src.encode("utf-8")).hexdigest()[:8]
    return f"{stem}_{digest}.{ext}"


_IMG_SRC_RE = re.compile(r'<img\s+[^>]*src="([^"]*)"')


def _collect_image_srcs(htmls: list[str] | None) -> list[str]:
    """TAPD-hosted image srcs referenced in the given HTML snippets
    (deduplicated, external URLs excluded), in first-seen order."""
    srcs: list[str] = []
    for html in htmls or []:
        for match in _IMG_SRC_RE.finditer(html or ""):
            src = match.group(1)
            if src and not src.startswith(("http://", "https://", "data:")):
                srcs.append(src)
    return list(dict.fromkeys(srcs))


def _html_to_md(html: str, image_exporter: ImageExporter | None = None,
                md_dir: Path | None = None) -> str:
    """Convert TAPD rich-text HTML to Markdown.

    Regex-based conversion ported from common/data_source/tapd_connector.py
    (field-tested against TAPD's editor markup). Images are routed through
    ``image_exporter.resolve`` so TAPD-hosted files land in the local
    images/ folder and links stay relative.
    """
    if not html:
        return ""

    md = html

    # Code blocks FIRST: the data-attribute cleanup below would strip the
    # data-type="codeBlock" marker this pattern relies on (the connector
    # runs it after, leaving code blocks to degrade to inline text here).
    def convert_code_block(match):
        lang = match.group(1) or ""
        code = match.group(2)
        code = re.sub(r"<[^>]+>", "", code)
        return f"\n```{lang}\n{code.strip()}\n```\n"

    md = re.sub(
        r'<div[^>]*data-type="codeBlock"[^>]*>.*?<pre[^>]*class="language-(\w+)"[^>]*>(.*?)</pre>.*?</div>',
        convert_code_block, md, flags=re.DOTALL,
    )

    # Remove data-* attributes
    md = re.sub(r'\s+data-[a-z-]+="[^"]*"', "", md)

    # Remove empty class attributes
    md = re.sub(r'\s+class=""', "", md)

    # Headers (h1-h6)
    md = re.sub(r"<h([1-6])([^>]*)>(.*?)</h\1>", r"\n### \3\n", md, flags=re.DOTALL)

    # Images: download TAPD-hosted ones, rewrite src to a local relative path
    def convert_img(match):
        attrs = match.group(0)
        alt_match = re.search(r'alt="([^"]*)"', attrs)
        src_match = re.search(r'src="([^"]*)"', attrs)
        alt = alt_match.group(1) if alt_match else ""
        src = src_match.group(1) if src_match else ""
        if src:
            if image_exporter is not None:
                src = image_exporter.resolve(src, md_dir)
            return f"![{alt}]({src})"
        return ""

    md = re.sub(r"<img\s+[^>]+>", convert_img, md)

    # Paragraphs
    md = re.sub(r"<p([^>]*)>(.*?)</p>", r"\2\n", md, flags=re.DOTALL | re.IGNORECASE)

    # Line breaks
    md = re.sub(r"<br\s*/?\s*>", "\n", md, flags=re.IGNORECASE)

    # Links (after images, so an image inside a link renders as [![alt](img)](href))
    def convert_link(match):
        href, text = match.group(1), match.group(2)
        if not text.strip():
            # TAPD wraps headings in empty anchor tags; keep them out of the output
            return ""
        return f"[{text}]({href})"

    md = re.sub(r'<a\s[^>]*href="([^"]*)"[^>]*>(.*?)</a>', convert_link, md, flags=re.DOTALL)

    # Bold / italic
    md = re.sub(r"<strong>(.*?)</strong>", r"**\1**", md, flags=re.DOTALL)
    md = re.sub(r"<b>(.*?)</b>", r"**\1**", md, flags=re.DOTALL)
    md = re.sub(r"<em>(.*?)</em>", r"*\1*", md, flags=re.DOTALL)
    md = re.sub(r"<i>(.*?)</i>", r"*\1*", md, flags=re.DOTALL)

    # Blockquote
    md = re.sub(r"<blockquote[^>]*>(.*?)</blockquote>", r"\n> \1\n", md, flags=re.DOTALL)

    # Lists
    md = re.sub(r"<li[^>]*>(.*?)</li>", r"\n- \1", md, flags=re.DOTALL)
    md = re.sub(r'<ol[^>]*start="\d+"[^>]*>', "\n", md)
    md = re.sub(r"<ul[^>]*>", "\n", md)
    md = re.sub(r"</(ul|ol)>", "", md)

    # Spans and remaining tags
    md = re.sub(r"<span[^>]*>(.*?)</span>", r"\1", md, flags=re.DOTALL)
    md = re.sub(r"<div[^>]*>\s*</div>", "", md)
    md = re.sub(r"<[^>]+>", "", md)

    # Collapse extra newlines
    md = re.sub(r"\n{3,}", "\n\n", md)

    # HTML entities (order matters: &amp; last)
    md = md.replace("&nbsp;", " ")
    md = md.replace("&lt;", "<")
    md = md.replace("&gt;", ">")
    md = md.replace("&quot;", '"')
    md = md.replace("&amp;", "&")

    return md.strip()


def _comments_to_md(comments: list[dict] | None, image_exporter: ImageExporter | None = None,
                    md_dir: Path | None = None) -> str:
    """Render a comment list as a Markdown section (ported from tapd_connector.py)."""
    if not comments:
        return ""
    lines = ["\n## 评论\n"]
    for c in comments:
        author = c.get("author", "未知")
        created = c.get("created", "")
        title = c.get("title", "")
        desc = _html_to_md(c.get("description", ""), image_exporter, md_dir)
        if title:
            lines.append(f"- **{author}** · {created} · {title}")
        else:
            lines.append(f"- **{author}** · {created}")
        if desc:
            lines.append(f"  > {desc}")
    return "\n".join(lines)


def _entry_to_markdown(entry: dict, entry_type: str, comments: list[dict] | None = None,
                       iteration_id: str = "", iteration_name: str = "",
                       image_exporter: ImageExporter | None = None,
                       md_dir: Path | None = None) -> str:
    """Render one TAPD bug/story as Markdown (format mirrors
    common/data_source/tapd_connector.py)."""
    info = _ENTRY_TYPE_INFO[entry_type]
    entry_id = entry.get("id", "")
    title = entry.get("title") or entry.get("name", "无标题")
    # TAPD multi-owner values can carry a trailing ";"
    owner = str(entry.get("owner", "")).strip().strip(";").strip()
    if iteration_name:
        iteration_cell = f"{iteration_name}（{iteration_id}）"
    else:
        iteration_cell = iteration_id

    # Field table. Bug-only rows (severity / resolution / version family:
    # version_report = found-in version, version_fix = fixed-in version) do
    # not exist on stories.
    rows = [
        (info["label"], entry_id),
        ("状态", entry.get("status", "")),
    ]
    if entry_type == ENTRY_TYPE_BUG:
        rows += [
            ("严重程度", entry.get("severity", "")),
            ("缺陷类型", entry.get("bugtype", "")),
        ]
    rows += [
        ("优先级", entry.get("priority", "")),
        ("负责人", owner),
        ("模块", entry.get("module", "")),
        ("迭代", iteration_cell),
        ("报告人", entry.get("reporter", "")),
    ]
    if entry_type == ENTRY_TYPE_BUG:
        rows += [
            ("解决结果", entry.get("resolution", "")),
            ("发现版本", entry.get("version_report", "")),
            ("修复版本", entry.get("version_fix", "")),
        ]
    rows += [
        ("创建时间", entry.get("created", "")),
        ("最后修改", entry.get("modified", "")),
    ]
    field_table = "\n".join(f"| {name} | {value} |" for name, value in rows)

    md = f"""# {title}

| 字段 | 值 |
|------|-----|
{field_table}

## 描述

{_html_to_md(entry.get("description", ""), image_exporter, md_dir)}
"""
    md += _comments_to_md(comments, image_exporter, md_dir)
    return md


def load_manifest(output_dir: Path) -> dict:
    """Load the incremental-export manifest (missing/malformed -> empty)."""
    path = output_dir / _MANIFEST_FILENAME
    if not path.is_file():
        return {}
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(manifest, dict):
            return manifest
        logger.warning("ignoring malformed manifest %s", path)
    except (OSError, ValueError) as e:
        logger.warning("could not read manifest %s: %s", path, e)
    return {}


def save_manifest(output_dir: Path, manifest: dict) -> None:
    path = output_dir / _MANIFEST_FILENAME
    path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("manifest saved to %s (%d entries)", path, len(manifest))


def _remove_stale_file(output_dir: Path, previous: dict | None, new_rel_path: str, folder: Path) -> None:
    """Delete the previous export file when an entry's file name changed
    (title edited) so the output folder does not accumulate duplicates."""
    if not previous or previous.get("file") in ("", new_rel_path):
        return
    stale = output_dir / previous["file"]
    try:
        # Only ever touch files we track, inside this type's own folder.
        if stale.is_file() and stale.parent == folder:
            stale.unlink()
            logger.info("removed stale export %s", previous["file"])
    except OSError as e:
        logger.warning("could not remove stale export %s: %s", previous["file"], e)


def _prune_stale(manifest: dict, output_dir: Path, entry_type: str, seen_keys: set[str]) -> int:
    """Drop manifest entries (and their files) absent from a full sweep."""
    folder = output_dir / _ENTRY_TYPE_INFO[entry_type]["folder"]
    prefix = f"{entry_type}:"
    removed = 0
    for key in list(manifest.keys()):
        if not key.startswith(prefix) or key in seen_keys:
            continue
        record = manifest.pop(key)
        rel = record.get("file", "")
        path = output_dir / rel
        try:
            if rel and path.is_file() and path.parent == folder:
                path.unlink()
                removed += 1
                logger.info("pruned %s (entry no longer in workspace)", rel)
        except OSError as e:
            logger.warning("could not prune %s: %s", rel, e)
    return removed


def export_entry_type(client: TapdClient, entry_type: str, output_dir: Path, manifest: dict,
                      image_exporter: ImageExporter, entry_filter: EntryFilter,
                      with_comments: bool, force: bool, dry_run: bool,
                      iteration_names: dict[str, str], limit: int = 0) -> dict:
    """Export one entry type; returns counters plus the set of keys seen.

    ``limit > 0`` stops after that many newly exported entries (previewing);
    unchanged/skipped entries do not count towards it.
    """
    info = _ENTRY_TYPE_INFO[entry_type]
    folder = output_dir / info["folder"]
    fetched = exported = skipped = filtered = 0
    seen: set[str] = set()
    if not dry_run:
        folder.mkdir(parents=True, exist_ok=True)

    for raw in client.iter_entries(entry_type):
        entry = raw.get(info["key"]) or {}
        fetched += 1
        entry_id = str(entry.get("id", "")).strip()
        if not entry_id:
            continue
        manifest_key = f"{entry_type}:{entry_id}"
        seen.add(manifest_key)

        if not entry_filter.match(entry):
            filtered += 1
            continue

        title = entry.get("title") or entry.get("name", "")
        modified = entry.get("modified", "") or entry.get("created", "")
        safe_title = _sanitize_filename(title)
        filename = f"{entry_id}_{safe_title}.md" if safe_title else f"{entry_id}.md"
        rel_path = f"{info['folder']}/{filename}"
        previous = manifest.get(manifest_key)
        if (not force and previous is not None
                and previous.get("modified") == modified
                and previous.get("file") == rel_path
                and (output_dir / rel_path).is_file()):
            skipped += 1
            continue

        comments = client.fetch_all_comments(entry_id, entry_type) if with_comments else []

        # Concurrent image download before rendering; resolve() only
        # serially re-fetches whatever this misses.
        image_exporter.prefetch(
            [entry.get("description", "")] + [c.get("description", "") for c in comments])

        # TAPD uses "0" for entries not attached to any iteration.
        iteration_id = str(entry.get("iteration_id") or "").strip()
        if iteration_id == "0":
            iteration_id = ""
        iteration_name = iteration_names.get(iteration_id, "") if iteration_id else ""

        markdown = _entry_to_markdown(entry, entry_type, comments, iteration_id,
                                      iteration_name, image_exporter, folder)
        if not markdown.endswith("\n"):
            markdown += "\n"

        if not dry_run:
            (output_dir / rel_path).write_text(markdown, encoding="utf-8")
            _remove_stale_file(output_dir, previous, rel_path, folder)
            manifest[manifest_key] = {"modified": modified, "file": rel_path}
        exported += 1

        if limit and exported >= limit:
            logger.info("[%s] reached --limit %d, stopping this type", info["endpoint"], limit)
            break

        if exported % 50 == 0:
            logger.info("[%s] exported %d entries so far", info["endpoint"], exported)

    return {"fetched": fetched, "exported": exported, "skipped": skipped,
            "filtered": filtered, "seen": seen}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="tapd_export.py",
        description="Export TAPD stories (requirements) and bugs to a local folder as Markdown.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""examples:
  # export everything (credentials via env vars)
  TAPD_API_USER=xxx TAPD_API_PASSWORD=yyy \\
  python tapd_export.py --workspace-id 123456 --output-dir ./tapd_docs

  # only open bugs owned by zhangsan, changed since 2026-11-01
  python tapd_export.py --workspace-id 123456 --types bug \\
      --owner zhangsan --exclude-status closed,rejected \\
      --since 2026-11-01 --output-dir ./tapd_docs
""")
    parser.add_argument("--workspace-id", default=os.environ.get("TAPD_WORKSPACE_ID", ""),
                        help="TAPD workspace id (env: TAPD_WORKSPACE_ID)")
    parser.add_argument("--api-user", default=os.environ.get("TAPD_API_USER", ""),
                        help="TAPD API user (env: TAPD_API_USER)")
    parser.add_argument("--api-password", default=os.environ.get("TAPD_API_PASSWORD", ""),
                        help="TAPD API password (env: TAPD_API_PASSWORD)")
    parser.add_argument("--output-dir", default="./tapd_export",
                        help="local folder to write Markdown files into (default: ./tapd_export)")
    parser.add_argument("--types", default="bug,story",
                        help="comma-separated entry types to export: bug, story (default: bug,story)")
    parser.add_argument("--since",
                        help="only entries modified on/after this time, Beijing time: YYYY-MM-DD[ HH:MM:SS]")
    parser.add_argument("--until",
                        help="only entries modified on/before this time, Beijing time: YYYY-MM-DD[ HH:MM:SS]")
    parser.add_argument("--status",
                        help="only entries whose status is in this comma-separated list")
    parser.add_argument("--exclude-status",
                        help="skip entries whose status is in this comma-separated list")
    parser.add_argument("--owner",
                        help="only entries owned by any of these comma-separated TAPD users")
    parser.add_argument("--reporter",
                        help="only entries reported by any of these comma-separated TAPD users")
    parser.add_argument("--no-comments", action="store_true",
                        help="skip fetching comments (much faster)")
    parser.add_argument("--no-images", action="store_true",
                        help="do not download inline images into images/")
    parser.add_argument("--image-workers", type=int, default=4,
                        help="concurrent threads for image downloads (default: 4)")
    parser.add_argument("--force", action="store_true",
                        help="re-export entries even when unchanged")
    parser.add_argument("--limit", type=int, default=0,
                        help="export at most N entries per type, 0 = unlimited (for previewing)")
    parser.add_argument("--prune", action="store_true",
                        help="delete local files of entries that disappeared from the workspace "
                             "(only takes effect when no other filter is set)")
    parser.add_argument("--dry-run", action="store_true",
                        help="show what would be exported without writing any file")
    parser.add_argument("--throttle", type=float, default=0.1,
                        help="minimum seconds between TAPD requests (default: 0.1, 0 disables)")
    parser.add_argument("--timeout", type=int, default=60,
                        help="per-request timeout in seconds (default: 60)")
    parser.add_argument("--quiet", action="store_true",
                        help="only log warnings and errors")
    return parser.parse_args(argv)


def _print_summary(args: argparse.Namespace, output_dir: Path, stats: dict,
                   image_exporter: ImageExporter, duration: float) -> None:
    lines = [
        "=" * 60,
        "TAPD export summary",
        "=" * 60,
        f"workspace : {args.workspace_id}",
        f"output    : {output_dir}",
        f"duration  : {duration:.1f}s",
    ]
    for entry_type, s in stats.items():
        lines.append(
            f"{entry_type:<7}   : fetched {s['fetched']}, exported {s['exported']}, "
            f"unchanged {s['skipped']}, filtered {s['filtered']}"
        )
    lines.append(f"images    : {image_exporter.downloaded} downloaded")
    lines.append("=" * 60)
    print("\n".join(lines))


def _fail(message: str) -> None:
    print(f"error: {message}", file=sys.stderr)
    sys.exit(1)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.quiet:
        logging.getLogger().setLevel(logging.WARNING)

    if not args.workspace_id:
        _fail("missing --workspace-id (or set TAPD_WORKSPACE_ID)")
    if not args.api_user or not args.api_password:
        _fail("missing --api-user / --api-password (or set TAPD_API_USER / TAPD_API_PASSWORD)")

    types = _parse_types(args.types)
    entry_filter = EntryFilter(
        since=_parse_beijing(args.since, "--since").timestamp() if args.since else None,
        until=_parse_beijing(args.until, "--until").timestamp() if args.until else None,
        statuses=set(_split_csv(args.status)),
        exclude_statuses=set(_split_csv(args.exclude_status)),
        owners=set(_split_csv(args.owner)),
        reporters=set(_split_csv(args.reporter)),
    )

    output_dir = Path(args.output_dir).expanduser().resolve()
    if not args.dry_run:
        output_dir.mkdir(parents=True, exist_ok=True)

    client = TapdClient(args.api_user, args.api_password, args.workspace_id,
                        timeout=args.timeout, throttle=args.throttle)
    image_exporter = ImageExporter(client, output_dir / "images",
                                    enabled=not args.no_images, workers=args.image_workers)
    if args.dry_run:
        image_exporter.enabled = False

    started = time.time()
    stats: dict[str, dict] = {}
    manifest = load_manifest(output_dir)
    # Snapshot at start: saving is keyed on the manifest actually changing,
    # so a run that fails before exporting anything leaves the file intact
    # while a mid-run failure still persists its partial progress.
    manifest_snapshot = {k: dict(v) for k, v in manifest.items()}
    error: str | None = None
    interrupted = False

    # Turn SIGTERM (kill / service stop) into the same interrupt path as
    # Ctrl+C so an aborted long run still persists its manifest.
    def _on_sigterm(signum, frame):
        raise KeyboardInterrupt()

    try:
        signal.signal(signal.SIGTERM, _on_sigterm)
    except (ValueError, OSError):
        pass  # not the main thread / unsupported platform

    try:
        for entry_type in types:
            count = client.fetch_entry_count(entry_type)
            logger.info("workspace %s: %d %ss in total", args.workspace_id, count, entry_type)

        iteration_names = client.fetch_all_iterations()
        if iteration_names:
            logger.info("loaded %d iteration names", len(iteration_names))

        for entry_type in types:
            stats[entry_type] = export_entry_type(
                client=client,
                entry_type=entry_type,
                output_dir=output_dir,
                manifest=manifest,
                image_exporter=image_exporter,
                entry_filter=entry_filter,
                with_comments=not args.no_comments,
                force=args.force,
                dry_run=args.dry_run,
                iteration_names=iteration_names,
                limit=args.limit,
            )

        # Pruning needs a full sweep: with --limit or filters, entries absent
        # from this run are not necessarily gone from the workspace.
        if args.prune and not args.dry_run and not args.limit and entry_filter.is_noop():
            for entry_type in types:
                _prune_stale(manifest, output_dir, entry_type, stats[entry_type]["seen"])
    except TapdApiError as e:
        error = str(e)
    except KeyboardInterrupt:
        interrupted = True

    if not args.dry_run and (error is None or manifest != manifest_snapshot):
        save_manifest(output_dir, manifest)

    if error is not None:
        _fail(error)
    if interrupted:
        print("interrupted; exported progress was saved to the manifest", file=sys.stderr)
        return 130

    _print_summary(args, output_dir, stats, image_exporter, time.time() - started)
    return 0


if __name__ == "__main__":
    sys.exit(main())
