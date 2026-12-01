"""Mark scheduled streams that never start as unavailable a day after their start."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlmodel import Session
from yt_dlp.utils import DownloadError

from core import youtube
from core.config import YouTubeChannelConfig, YouTubeConfig
from core.state import ArchiveProgress, StateStore, Video, utcnow
from core.youtube import ScheduledStreamMissedError, ScheduledStreamPendingError
from tests.test_scan_load import UNRESOLVED, run_publication, video_row
from tests.test_service_coverage import CHANNEL, VIDEO, service_with
from tests.test_service_liveness import notification_service
from tests.test_youtube_coverage import complete_metadata

NOW = datetime(2026, 12, 1, 12, tzinfo=UTC)
UPCOMING = replace(UNRESOLVED, live_status="is_upcoming", replay_ready=False)


def upcoming_info(scheduled: datetime | None, **changes: Any) -> dict[str, Any]:
    return complete_metadata(
        live_status="is_upcoming",
        release_timestamp=scheduled.timestamp() if scheduled else None,
        timestamp=None,
        **changes,
    )


def sequenced_downloader(
    monkeypatch: pytest.MonkeyPatch, *outcomes: Any
) -> list[dict[str, Any]]:
    options_seen: list[dict[str, Any]] = []
    remaining = list(outcomes)

    class FakeYoutubeDL:
        def __init__(self, options: dict[str, Any]) -> None:
            options_seen.append(options)

        def __enter__(self) -> FakeYoutubeDL:
            return self

        def __exit__(self, *args: object) -> None:
            pass

        def extract_info(self, url: str, *, download: bool) -> Any:
            outcome = remaining.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

    monkeypatch.setattr(youtube, "YoutubeDL", FakeYoutubeDL)
    return options_seen


def test_scheduled_stream_error_judges_the_scheduled_start() -> None:
    judge = youtube._scheduled_stream_error
    assert judge(complete_metadata(), NOW) is None
    assert judge(upcoming_info(None, upload_date=None), NOW) is None

    missed = judge(upcoming_info(NOW - timedelta(hours=24)), NOW)
    assert isinstance(missed, ScheduledStreamMissedError)
    assert "within 24 hours of 2026-11-30 12:00 UTC" in str(missed)

    pending = judge(upcoming_info(NOW - timedelta(hours=23)), NOW)
    assert isinstance(pending, ScheduledStreamPendingError)
    assert pending.check_at == NOW + timedelta(hours=1)

    # Without a scheduled start, the page date stands in for it.
    dated = judge(upcoming_info(None, upload_date="20190923"), NOW)
    assert isinstance(dated, ScheduledStreamMissedError)


def test_full_metadata_reports_scheduled_streams() -> None:
    with pytest.raises(ScheduledStreamMissedError):
        youtube._full_metadata(upcoming_info(None, upload_date="20190923"), VIDEO.id)
    with pytest.raises(ScheduledStreamPendingError):
        youtube._full_metadata(upcoming_info(utcnow() + timedelta(days=3)), VIDEO.id)


def test_offline_stream_is_read_again_without_formats_to_find_its_schedule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    options = sequenced_downloader(
        monkeypatch,
        DownloadError(f"ERROR: [youtube] {VIDEO.id}: Offline."),
        upcoming_info(None, upload_date="20190923"),
    )

    with pytest.raises(ScheduledStreamMissedError):
        youtube.YouTubeClient().video_metadata(VIDEO.id)

    assert "ignore_no_formats_error" not in options[0]
    assert options[1]["ignore_no_formats_error"] is True


@pytest.mark.parametrize(
    "probe",
    [DownloadError("network broke"), None, complete_metadata(live_status="was_live")],
)
def test_unjudged_offline_stream_keeps_its_original_error(
    monkeypatch: pytest.MonkeyPatch, probe: Any
) -> None:
    sequenced_downloader(
        monkeypatch, DownloadError("This live event will begin in 3 days."), probe
    )

    with pytest.raises(RuntimeError, match="live event will begin") as raised:
        youtube.YouTubeClient().video_metadata(VIDEO.id)
    assert type(raised.value) is RuntimeError


@pytest.mark.parametrize(
    "error",
    [
        DownloadError("network broke"),
        DownloadError("Video unavailable. The stream is offline"),
    ],
)
def test_other_failures_do_not_read_the_page_again(
    monkeypatch: pytest.MonkeyPatch, error: DownloadError
) -> None:
    options = sequenced_downloader(monkeypatch, error)

    with pytest.raises(RuntimeError):
        youtube.YouTubeClient().video_metadata(VIDEO.id)
    assert len(options) == 1


def archival_state(tmp_path: Path, **route: Any) -> StateStore:
    state = StateStore(tmp_path / "saga.sqlite")
    config = YouTubeChannelConfig(
        "@channel", ("https://discord.com/api/webhooks/1/token",), **route
    )
    state.register_channel(config.reference, CHANNEL)
    state.synchronize_subscriptions(
        [(YouTubeConfig("primary", (config,)), ((CHANNEL.id, config),))]
    )
    state.establish_baseline(CHANNEL.id, ())
    return state


def progress_row(state: StateStore, video_id: str = VIDEO.id) -> ArchiveProgress:
    with Session(state.engine) as session:
        row = session.get(ArchiveProgress, video_id)
        assert row is not None
        return row


def test_upcoming_streams_wait_until_they_are_overdue_then_become_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Youtube:
        calls = 0
        error: Exception = RuntimeError("unset")

        def video_metadata(self, video_id: str) -> Any:
            self.calls += 1
            raise self.error

    client = Youtube()
    deadline = utcnow() + timedelta(days=3)
    pending = ScheduledStreamPendingError("starts later")
    pending.check_at = deadline
    client.error = pending
    state, saga = notification_service(tmp_path, client)
    try:
        # Notified streams are claimed too, so a cancelled one is still noticed.
        state.record_discoveries(CHANNEL.id, (UPCOMING,), backfill=False)
        assert video_row(state).notification_eligible
        run_publication(saga, monkeypatch, retries=3)
        row = video_row(state)
        assert client.calls == 1
        assert row.publication_failure == "transient"
        assert row.publication_retry_at == deadline
        assert state.claim_publication((CHANNEL.id,)) is None

        client.error = ScheduledStreamMissedError("did not start")
        later = deadline + timedelta(seconds=1)
        assert state.claim_publication((CHANNEL.id,), now=later) is not None
        with Session(state.engine) as session:
            video = session.get(Video, VIDEO.id)
            assert video is not None
            video.publication_retry_at = None
            session.add(video)
            session.commit()
        run_publication(saga, monkeypatch, retries=3)
        row = video_row(state)
        assert client.calls == 2
        assert row.publication_failure == "permanent"
        assert row.publication_error == "ScheduledStreamMissedError: did not start"
        assert (
            state.claim_publication((CHANNEL.id,), now=later + timedelta(days=9))
            is None
        )
        now = utcnow()
        state.initialize_report_checkpoint(now - timedelta(days=1), "0 0 * * *")
        report = state.create_report_snapshot(now - timedelta(days=1), now, now)
        assert report is not None and report.awaiting_replay == 0
    finally:
        state.close()


def test_upcoming_stream_with_a_date_is_still_checked(tmp_path: Path) -> None:
    calls: list[str] = []

    class State:
        def notification_baseline(self, channel_id: str) -> datetime:
            return NOW

        def record_missed_stream(self, video_id: str, error: str) -> None:
            calls.append(error)

    class Youtube:
        def video_metadata(self, video_id: str) -> Any:
            raise ScheduledStreamMissedError("did not start")

    service = service_with(tmp_path, State(), Youtube())
    dated = replace(UPCOMING, published_at=NOW, published_precise=True)

    assert service._resolve_publications(CHANNEL, (dated,), {dated.id}) == (dated,)
    assert calls == ["ScheduledStreamMissedError: did not start"]


def test_missed_stream_marks_waiting_archive_work_unavailable(tmp_path: Path) -> None:
    state = archival_state(tmp_path)
    try:
        with pytest.raises(LookupError):
            state.record_missed_stream("missing", "error")
        # A listed video whose page turns out to be a dead stream.
        state.record_discoveries(CHANNEL.id, (UNRESOLVED,), backfill=True)
        assert progress_row(state).status == "metadata"
        state.record_missed_stream(
            VIDEO.id, "ScheduledStreamMissedError: gone", now=NOW
        )
        progress = progress_row(state)
        assert progress.status == "unavailable"
        assert progress.failure_phase == "metadata"
        assert progress.last_error == "ScheduledStreamMissedError: gone"
        assert progress.updated_at == NOW

        # An unchanged listing does not bring it back.
        state.record_discoveries(CHANNEL.id, (UNRESOLVED,), backfill=True)
        assert progress_row(state).status == "unavailable"
    finally:
        state.close()


@pytest.mark.parametrize(
    "changes", [{"claimed_at": NOW}, {"status": "download"}], ids=["claimed", "later"]
)
def test_missed_stream_leaves_active_archive_work_alone(
    tmp_path: Path, changes: dict[str, Any]
) -> None:
    state = archival_state(tmp_path)
    try:
        state.record_discoveries(CHANNEL.id, (UNRESOLVED,), backfill=True)
        with Session(state.engine) as session:
            progress = session.get(ArchiveProgress, VIDEO.id)
            assert progress is not None
            for name, value in changes.items():
                setattr(progress, name, value)
            session.add(progress)
            session.commit()
        state.record_missed_stream(VIDEO.id, "ScheduledStreamMissedError: gone")
        assert progress_row(state).status == changes.get("status", "metadata")
        assert video_row(state).publication_failure == "permanent"
    finally:
        state.close()


def test_missed_upcoming_stream_is_recorded_then_restored_when_it_airs(
    tmp_path: Path,
) -> None:
    state = archival_state(tmp_path)
    stream = replace(UPCOMING, content_type="livestream")
    try:
        state.record_discoveries(CHANNEL.id, (stream,), backfill=True)
        with Session(state.engine) as session:
            assert session.get(ArchiveProgress, VIDEO.id) is None
        state.record_missed_stream(VIDEO.id, "ScheduledStreamMissedError: gone")
        assert progress_row(state).status == "unavailable"

        # Going live clears the verdict; the replay later restores archival.
        state.record_discoveries(
            CHANNEL.id, (replace(stream, live_status="is_live"),), backfill=True
        )
        row = video_row(state)
        assert row.publication_failure is None and row.publication_error is None
        assert progress_row(state).status == "unavailable"
        state.record_missed_stream(VIDEO.id, "ScheduledStreamMissedError: gone")
        state.record_discoveries(
            CHANNEL.id,
            (replace(stream, live_status="was_live", replay_ready=True),),
            backfill=True,
        )
        progress = progress_row(state)
        assert progress.status == "metadata"
        assert progress.last_error is None and progress.failure_phase is None
    finally:
        state.close()


@pytest.mark.parametrize("last_error", [None, "VideoUnavailableError: gone"])
def test_restored_stream_keeps_other_unavailable_verdicts(
    tmp_path: Path, last_error: str | None
) -> None:
    state = archival_state(tmp_path)
    try:
        state.record_discoveries(CHANNEL.id, (UPCOMING,), backfill=True)
        state.record_missed_stream(VIDEO.id, "ScheduledStreamMissedError: gone")
        state.update_archive(VIDEO.id, last_error=last_error)
        state.record_discoveries(
            CHANNEL.id,
            (replace(UPCOMING, live_status="was_live", replay_ready=True),),
            backfill=True,
        )
        assert progress_row(state).status == "unavailable"
    finally:
        state.close()


def test_restored_stream_without_archive_work_is_queued_normally(
    tmp_path: Path,
) -> None:
    state = archival_state(tmp_path, livestreams=False)
    stream = replace(UPCOMING, content_type="livestream")
    try:
        state.record_discoveries(CHANNEL.id, (stream,), backfill=True)
        state.record_missed_stream(VIDEO.id, "ScheduledStreamMissedError: gone")
        with Session(state.engine) as session:
            assert session.get(ArchiveProgress, VIDEO.id) is None
        state.record_discoveries(
            CHANNEL.id,
            (replace(stream, live_status="was_live", replay_ready=True),),
            backfill=True,
        )
        assert video_row(state).publication_failure is None
    finally:
        state.close()


def test_missed_stream_without_archival_only_stops_checking(tmp_path: Path) -> None:
    state, _ = notification_service(tmp_path, object())
    try:
        state.record_discoveries(CHANNEL.id, (UPCOMING,), backfill=True)
        state.record_missed_stream(VIDEO.id, "ScheduledStreamMissedError: gone")
        assert video_row(state).publication_failure == "permanent"
        with Session(state.engine) as session:
            assert session.get(ArchiveProgress, VIDEO.id) is None
    finally:
        state.close()
