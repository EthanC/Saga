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


def drop_video_timestamps(path: Path, frame: int) -> None:
    """Clear one video PES header's PTS/DTS flags, as YouTube's HLS inputs do."""
    data = bytearray(path.read_bytes())
    seen = 0
    for start in range(0, len(data), 188):
        if not data[start + 1] & 0x40:
            continue
        adaptation = data[start + 4] + 1 if data[start + 3] & 0x20 else 0
        pes = start + 4 + adaptation
        if data[pes : pes + 4] == b"\x00\x00\x01\xe0":
            seen += 1
            if seen == frame:
                data[pes + 7] &= 0x3F
                path.write_bytes(data)
                return
    raise AssertionError("video frame not found")


def packets(path: Path) -> list[str]:
    return subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "v",
            "-show_entries",
            "packet=pts_time",
            "-of",
            "csv=p=0",
            str(path),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    ).stdout.split()


@pytest.mark.skipif(
    shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None,
    reason="ffmpeg and ffprobe are not installed",
)
def test_combined_hls_input_with_missing_timestamps_merges(tmp_path: Path) -> None:
    served = tmp_path / "served"
    served.mkdir()
    clip = served / "clip.ts"
    subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc=size=64x64:rate=10:duration=2",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=sample_rate=44100:channel_layout=mono",
            "-shortest",
            "-c:v",
            "mpeg4",
            # Reordered frames keep ffmpeg from deriving the missing timestamp.
            "-bf",
            "2",
            "-c:a",
            "aac",
            str(clip),
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    drop_video_timestamps(clip, 5)
    assert sum(value.startswith("N/A") for value in packets(clip)) == 1
    (served / "clip.m3u8").write_text(
        "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:2\n"
        "#EXTINF:2.0,\nclip.ts\n#EXT-X-ENDLIST\n"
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
            "hls_prefer_native": True,
        }
        with _single_merging_downloader(YoutubeDL)(options) as downloader:
            url = f"http://127.0.0.1:{server.server_port}/clip.m3u8"
            assert downloader.download([url]) == 0
        server.shutdown()
    times = packets(output / "merging.mkv")
    assert len(times) == 20 and not any(value.startswith("N/A") for value in times)
    verify_media(output / "merging.mkv")
