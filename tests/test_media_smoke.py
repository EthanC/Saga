import shutil
import subprocess
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from typing import Any

import pytest
from yt_dlp import YoutubeDL

from core.staging import DOWNLOAD_FORMAT
from core.youtube import _single_merging_downloader, verify_media


@pytest.mark.skipif(
    shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None,
    reason="ffmpeg and ffprobe are not installed",
)
def test_ffmpeg_merge_and_ffprobe_inspection(tmp_path: Path) -> None:
    output = tmp_path / "smoke.mkv"
    subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=size=16x16:rate=1:duration=1",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=sample_rate=8000:channel_layout=mono",
            "-shortest",
            "-c:v",
            "mpeg4",
            "-c:a",
            "aac",
            str(output),
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )

    media = verify_media(output)

    assert media.path == output
    assert media.size == output.stat().st_size
    assert len(media.md5) == 32
    assert len(media.sha1) == 40


@pytest.mark.skipif(
    shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None,
    reason="ffmpeg and ffprobe are not installed",
)
def test_single_combined_format_downloads_as_input_and_merges(tmp_path: Path) -> None:
    served = tmp_path / "served"
    served.mkdir()
    subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=size=16x16:rate=1:duration=1",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=sample_rate=8000:channel_layout=mono",
            "-shortest",
            "-c:v",
            "mpeg4",
            "-c:a",
            "aac",
            str(served / "clip.mp4"),
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, directory=str(served), **kwargs)

        def log_message(self, format: str, *args: Any) -> None:
            pass

    output = tmp_path / "operation"
    output.mkdir()
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        options = {
            "quiet": True,
            "format": DOWNLOAD_FORMAT,
            "merge_output_format": "mkv",
            "outtmpl": {"default": str(output / "merging.%(ext)s")},
            "keepvideo": True,
        }
        with _single_merging_downloader(YoutubeDL)(options) as downloader:
            url = f"http://127.0.0.1:{server.server_port}/clip.mp4"
            assert downloader.download([url]) == 0
        server.shutdown()
    assert sorted(path.name for path in output.iterdir()) == [
        "merging.fmp4.mp4",
        "merging.mkv",
    ]
    verify_media(output / "merging.mkv")
