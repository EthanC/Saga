"""Generate durable scheduled reports and deliver them through Discord."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from clyde import AllowedMentions, Markdown, Timestamp, Webhook
from clyde.components import Container, Seperator, SeperatorSpacing, TextDisplay
from clyde.webhook import MessageFlags
from cronsim import CronSim

from core.state import Report


@dataclass(frozen=True, slots=True)
class ReportWindow:
    """Represent one closed UTC reporting interval."""

    start: datetime
    end: datetime


def latest_report_boundary(
    now: datetime, schedule: str, finalization_grace: float
) -> datetime:
    """Return the latest cron boundary whose grace period has elapsed."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("current time must be timezone-aware")
    if finalization_grace <= 0:
        raise ValueError("report finalization grace must be positive")
    cutoff = (now - timedelta(seconds=finalization_grace)).astimezone(UTC)
    # Five-field cron occurrences are minute-aligned. Advancing to the next
    # minute lets reverse iteration include a boundary exactly at the cutoff.
    cursor = cutoff.replace(second=0, microsecond=0) + timedelta(minutes=1)
    return next(CronSim(schedule, cursor, reverse=True))


def next_report_window(
    last_end: datetime, now: datetime, schedule: str, finalization_grace: float
) -> ReportWindow | None:
    """Return the next closed cron window without skipping persisted windows."""
    start = _as_utc(last_end)
    end = next(CronSim(schedule, start))
    if end > latest_report_boundary(now, schedule, finalization_grace):
        return None
    return ReportWindow(start, end)


def report_has_activity(report: Report) -> bool:
    """Return whether a snapshot warrants a Discord message."""
    return bool(
        _discovered(report) or report.media_archived or _remaining_lines(report)
    )


def build_report_webhook(report: Report, webhook_url: str) -> Webhook:
    """Construct Saga's compact Components V2 report message."""
    statistics = Markdown.bulleted_list(
        _progress_lines(report) + _remaining_lines(report)
    )
    footer = Markdown.subtext(
        f"Report for {Timestamp.short_date(_as_utc(report.window_start))} to "
        f"{Timestamp.short_date(_as_utc(report.window_end))} "
        f"(Generated {Timestamp.relative_time(_as_utc(report.generated_at))})"
    )
    container = Container(
        components=[
            TextDisplay(content=Markdown.header_2("YouTube Archival Report")),
            TextDisplay(content=statistics),
            Seperator(divider=True, spacing=SeperatorSpacing.SMALL),
            TextDisplay(content=footer),
        ],
        accent_color=0xFF0000,
    )
    webhook = Webhook(
        url=webhook_url, allowed_mentions=AllowedMentions(parse=[], replied_user=False)
    )
    webhook.set_wait(True)
    webhook.add_component(container)
    if not webhook.get_flag(MessageFlags.IS_COMPONENTS_V2):
        raise RuntimeError("Components V2 flag was not set")
    return webhook


async def send_report(report: Report, webhook_url: str, timeout: float) -> str:
    """Send one frozen report and return Discord's message ID."""
    webhook = build_report_webhook(report, webhook_url)
    async with asyncio.timeout(timeout):
        response = await webhook.execute_async()
    data: Any = response.json()
    message_id: Any = data.get("id") if isinstance(data, dict) else None
    if not isinstance(message_id, str) or not message_id:
        raise RuntimeError("Discord report delivery returned no message ID")
    return message_id


type Line = str | dict[str, str | int]


def _progress_lines(report: Report) -> list[Line]:
    """Summarize window and lifetime progress for discovery and uploads."""
    kinds = (
        ("Videos", report.discovered_videos, report.lifetime_discovered_videos),
        ("Shorts", report.discovered_shorts, report.lifetime_discovered_shorts),
        (
            "Livestreams",
            report.discovered_livestreams,
            report.lifetime_discovered_livestreams,
        ),
    )
    lifetime = sum(total for _, _, total in kinds)
    lines: list[Line] = [
        _stat("Videos Discovered", f"{_discovered(report):,}", f"{lifetime:,}")
    ]
    if lifetime != report.lifetime_discovered_videos:
        lines.extend(
            _detail(f"{label}: {value:,} | {total:,} Lifetime")
            for label, value, total in kinds
            if total
        )
    legacy = report.semantics_version < 2
    lines += [
        _stat(
            "Media Archived" if legacy else "Videos Uploaded",
            f"{report.media_archived:,}",
            f"{report.lifetime_media_archived:,}",
        ),
        _stat(
            "Media Preserved" if legacy else "Bytes Uploaded",
            format_bytes(report.media_bytes),
            format_bytes(report.lifetime_media_bytes),
        ),
    ]
    return lines


def _remaining_lines(report: Report) -> list[Line]:
    """Summarize the work Saga still has queued."""
    lines: list[Line] = []
    if report.unfinished_workflows:
        lines.append(_value("Awaiting Archival", report.unfinished_workflows))
        lines.extend(
            _detail(f"{label}: {value:,}")
            for label, value in (
                ("Awaiting Download", report.pending_downloads),
                ("Awaiting Upload", report.ready_uploads),
                ("Uploading", report.active_transfers),
                ("Reconciling", report.uncertain_transfers),
            )
            if value
        )
    if report.awaiting_replay:
        lines.append(_value("Awaiting Replay", report.awaiting_replay))
    derives = (
        report.derives_pending
        + report.derives_requested
        + report.derives_running
        + report.derives_paused
    )
    if report.derive_policy is not None and derives:
        lines.append(_value("Awaiting Derivation", derives))
        if report.derive_lag_seconds is not None:
            oldest = _as_utc(report.generated_at) - timedelta(
                seconds=report.derive_lag_seconds
            )
            lines.append(_detail(f"Oldest Queued: {Timestamp.relative_time(oldest)}"))
    if report.webpage_pending:
        lines.append(_value("Awaiting Webpage Capture", report.webpage_pending))
    if report.validation_pending:
        lines.append(_value("Awaiting Validation", report.validation_pending))
    return lines


def _stat(label: str, period: str, lifetime: str) -> str:
    """Format a window value beside its lifetime total."""
    return f"{label}: {Markdown.bold(period)} | {Markdown.bold(lifetime)} Lifetime"


def _value(label: str, value: int) -> str:
    """Format one bold count after its label."""
    return f"{label}: {Markdown.bold(f'{value:,}')}"


def _detail(value: str) -> dict[str, str | int]:
    """Return a sub-bullet beneath the preceding report line."""
    return {"value": value, "indent": 1}


def _discovered(report: Report) -> int:
    """Return how many uploads of any kind the window discovered."""
    return (
        report.discovered_videos
        + report.discovered_shorts
        + report.discovered_livestreams
    )


def format_bytes(value: int) -> str:
    """Format a non-negative byte count with binary units."""
    size = float(max(0, value))
    units = ("B", "KiB", "MiB", "GiB", "TiB", "PiB")
    for unit in units:
        if size < 1024 or unit == units[-1]:
            return f"{int(size):,} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    raise AssertionError("unreachable")  # pragma: no cover


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
