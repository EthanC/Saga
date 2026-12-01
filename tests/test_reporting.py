import asyncio
from datetime import UTC, datetime
from typing import Any

import pytest
from clyde import AllowedMentions
from clyde.components import Container, Seperator, TextDisplay
from clyde.webhook import MessageFlags

from core import reporting
from core.state import Report

WEBHOOK = "https://discord.com/api/webhooks/123/token"


def report(**values: Any) -> Report:
    result = Report(
        id=1,
        window_start=datetime(2026, 1, 1, tzinfo=UTC),
        window_end=datetime(2026, 1, 2, tzinfo=UTC),
        generated_at=datetime(2026, 1, 2, 0, 5, tzinfo=UTC),
    )
    for name, value in values.items():
        setattr(result, name, value)
    return result


def test_cron_windows_observe_finalization_grace() -> None:
    schedule = "0 0 * * *"
    last_end = datetime(2026, 1, 1, tzinfo=UTC)

    assert (
        reporting.next_report_window(
            last_end, datetime(2026, 1, 2, 0, 4, 59, tzinfo=UTC), schedule, 300
        )
        is None
    )
    window = reporting.next_report_window(
        last_end, datetime(2026, 1, 2, 0, 5, tzinfo=UTC), schedule, 300
    )
    assert window == reporting.ReportWindow(
        datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC)
    )


def test_cron_windows_can_have_variable_lengths() -> None:
    window = reporting.next_report_window(
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 2, 1, 0, 1, tzinfo=UTC),
        "0 0 1 * *",
        60,
    )

    assert window == reporting.ReportWindow(
        datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 2, 1, tzinfo=UTC)
    )


def test_window_helpers_validate_inputs() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        reporting.latest_report_boundary(datetime(2026, 1, 1), "* * * * *", 5)
    with pytest.raises(ValueError, match="positive"):
        reporting.latest_report_boundary(datetime.now(UTC), "* * * * *", 0)
    assert reporting.latest_report_boundary(
        datetime(2026, 1, 1, 0, 1, 30, tzinfo=UTC), "* * * * *", 30
    ) == datetime(2026, 1, 1, 0, 1, tzinfo=UTC)


def test_report_activity_ignores_active_channels_alone() -> None:
    assert reporting.report_has_activity(report(active_channels=4)) is False
    assert reporting.report_has_activity(report(awaiting_replay=1)) is True


def test_build_report_webhook_uses_exact_component_shape() -> None:
    webhook = reporting.build_report_webhook(
        report(
            discovered_videos=1,
            discovered_shorts=2,
            discovered_livestreams=3,
            lifetime_discovered_videos=10,
            lifetime_discovered_shorts=20,
            lifetime_discovered_livestreams=30,
            media_archived=2,
            lifetime_media_archived=8,
            media_bytes=1024,
            lifetime_media_bytes=1024**2,
            active_channels=4,
            unfinished_workflows=5,
            awaiting_replay=1,
            unavailable=2,
            operator_action=3,
        ),
        WEBHOOK,
    )

    assert webhook._query_params == {"wait": "True"}
    assert isinstance(webhook.allowed_mentions, AllowedMentions)
    assert webhook.allowed_mentions.parse == []
    assert webhook.allowed_mentions.replied_user is False
    assert webhook.get_flag(MessageFlags.IS_COMPONENTS_V2)
    assert isinstance(webhook.components, list)
    assert len(webhook.components) == 1
    container = webhook.components[0]
    assert isinstance(container, Container)
    assert [type(component) for component in container.components] == [
        TextDisplay,
        TextDisplay,
        Seperator,
        TextDisplay,
    ]
    heading = container.components[0]
    counts = container.components[1]
    separator = container.components[2]
    footer = container.components[3]
    assert isinstance(heading, TextDisplay)
    assert isinstance(counts, TextDisplay)
    assert isinstance(separator, Seperator)
    assert isinstance(footer, TextDisplay)
    assert heading.content == "## YouTube Archival Report"
    statistics = counts.content
    assert statistics == (
        "- Videos Discovered: **6** | **60** Lifetime\n"
        "  - Videos: 1 | 10 Lifetime\n"
        "  - Shorts: 2 | 20 Lifetime\n"
        "  - Livestreams: 3 | 30 Lifetime\n"
        "- Videos Uploaded: **2** | **8** Lifetime\n"
        "- Bytes Uploaded: **1.0 KiB** | **1.0 MiB** Lifetime\n"
        "- Awaiting Archival: **5**\n"
        "- Awaiting Replay: **1**"
    )
    assert separator.divider is True
    assert footer.content.startswith("-# Report for")
    assert "\n" not in footer.content
    assert not isinstance(webhook.content, str)
    assert not isinstance(webhook.embeds, list)


def statistics_text(value: Report) -> str:
    components = reporting.build_report_webhook(value, WEBHOOK).components
    assert isinstance(components, list)
    container = components[0]
    assert isinstance(container, Container)
    counts = container.components[1]
    assert isinstance(counts, TextDisplay)
    return counts.content


def test_report_lists_only_progress_and_remaining_work() -> None:
    text = statistics_text(
        report(
            media_archived=0,
            unfinished_workflows=10,
            pending_downloads=4,
            ready_uploads=3,
            active_transfers=2,
            uncertain_transfers=1,
            failed_transfers=3,
            item_throttled=1,
            item_throttled_items='["item"]',
            recovered_uploads=7,
            ia_tasks_outstanding=1203,
            ia_tasks_error=4,
            derive_policy="deferred",
            derives_pending=2,
            derives_requested=1,
            derives_done=50,
            webpage_pending=2,
            webpage_completed=9,
            validation_pending=1,
            validation_passed=9,
            validation_failed=1,
            webpage_failed=2,
        )
    )

    assert text == (
        "- Videos Discovered: **0** | **0** Lifetime\n"
        "- Videos Uploaded: **0** | **0** Lifetime\n"
        "- Bytes Uploaded: **0 B** | **0 B** Lifetime\n"
        "- Awaiting Archival: **10**\n"
        "  - Awaiting Download: 4\n"
        "  - Awaiting Upload: 3\n"
        "  - Uploading: 2\n"
        "  - Reconciling: 1\n"
        "- Awaiting Derivation: **3**\n"
        "- Awaiting Webpage Capture: **2**\n"
        "- Awaiting Validation: **1**"
    )


def test_report_labels_legacy_snapshots_as_archived() -> None:
    text = statistics_text(report(media_archived=1, media_bytes=1, semantics_version=1))
    assert "- Media Archived: **1** | **0** Lifetime\n" in text
    assert "- Media Preserved: **1 B** | **0 B** Lifetime" in text


def test_report_activity_ignores_terminal_outcomes() -> None:
    for outcome in ("unavailable", "operator_action", "derives_failed"):
        assert reporting.report_has_activity(report(**{outcome: 3})) is False
    assert reporting.report_has_activity(report(validation_failed=3)) is False
    assert reporting.report_has_activity(report(webpage_failed=3)) is False
    assert reporting.report_has_activity(report(validation_expired=3)) is False
    assert reporting.report_has_activity(report(derives_pending=3)) is False
    assert reporting.report_has_activity(
        report(derives_pending=3, derive_policy="deferred")
    )
    assert reporting.report_has_activity(report(discovered_shorts=1))
    assert reporting.report_has_activity(report(media_archived=1))


def test_build_report_requires_components_v2_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeWebhook:
        def __init__(self, **_: Any) -> None:
            pass

        def set_wait(self, _: bool) -> None:
            pass

        def add_component(self, _: Any) -> None:
            pass

        def get_flag(self, _: Any) -> bool:
            return False

    monkeypatch.setattr(reporting, "Webhook", FakeWebhook)

    with pytest.raises(RuntimeError, match="Components V2"):
        reporting.build_report_webhook(report(), WEBHOOK)


@pytest.mark.parametrize("payload", [None, {}, {"id": ""}, {"id": 123}])
def test_send_report_rejects_missing_message_id(
    monkeypatch: pytest.MonkeyPatch, payload: Any
) -> None:
    class Response:
        def json(self) -> Any:
            return payload

    class FakeWebhook:
        async def execute_async(self) -> Response:
            return Response()

    monkeypatch.setattr(reporting, "build_report_webhook", lambda *_: FakeWebhook())

    with pytest.raises(RuntimeError, match="no message ID"):
        asyncio.run(reporting.send_report(report(), WEBHOOK, 1))


def test_send_report_returns_waited_message_id(monkeypatch: pytest.MonkeyPatch) -> None:
    class Response:
        def json(self) -> dict[str, str]:
            return {"id": "message-id"}

    class FakeWebhook:
        async def execute_async(self) -> Response:
            await asyncio.sleep(0)
            return Response()

    monkeypatch.setattr(reporting, "build_report_webhook", lambda *_: FakeWebhook())

    assert asyncio.run(reporting.send_report(report(), WEBHOOK, 1)) == "message-id"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (-1, "0 B"),
        (1023, "1,023 B"),
        (1024, "1.0 KiB"),
        (1024**3, "1.0 GiB"),
        (1024**6, "1024.0 PiB"),
    ],
)
def test_format_bytes(value: int, expected: str) -> None:
    assert reporting.format_bytes(value) == expected
