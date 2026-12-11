"""Uploads the Archive refuses as suspected spam wait for the operator."""

import json
import pickle
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from archivist import (
    InternetArchiveUploadError,
    InternetArchiveUploadResult,
    RateLimitError,
    SpamRejectionError,
)
from loguru import logger

from core import archival, maintenance
from core.archival import _creates_item, _error_text
from core.archive_errors import SPAM_REFUSED, failure_facts, incident_category
from core.archive_retry import retryable_error
from core.state import StateStore, _as_utc, utcnow
from tests.test_archival import FakeGateway, saved, seed_upload, settings
from tests.test_archive_classification import wire
from tests.test_archive_derives import write_env
from tests.test_archive_retry import clock as clock
from tests.test_archive_retry import gate, paced, processor, upload
from tests.test_item_throttle import job, ready

# Synthetic: the phrase is the one the official client matches.
RESOURCE = (
    "Your upload of an-item from username owner@example.com appears to be spam. "
    "If you believe this is a mistake, contact info@archive.org"
)
BODY = (
    "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message>"
    "<Resource>{}</Resource><RequestId>spam-request</RequestId></Error>"
)


def refused(
    identifier: str, phase: str = "item-create", resource: str = RESOURCE
) -> InternetArchiveUploadError:
    return InternetArchiveUploadError(
        InternetArchiveUploadResult(identifier, ()),
        SpamRejectionError(
            "Internet Archive item request returned HTTP 503",
            status_code=503,
            service_code="SlowDown",
            service_message="Please reduce your request rate.",
            service_resource=resource,
            request_id="spam-request",
            request_phase=phase,
        ),
    )


@pytest.mark.parametrize(
    "resource,kind", [(RESOURCE, SPAM_REFUSED), ("Queue is full", "rate_limit")]
)
def test_real_refusal_replies_are_classified_by_their_resource_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resource: str, kind: str
) -> None:
    store = StateStore(tmp_path / "saga.sqlite")
    _, media, frozen = seed_upload(store, tmp_path)
    wire(monkeypatch, "item-create", 503, BODY.format(resource), frozen.identifier)
    with pytest.raises(InternetArchiveUploadError) as raised:
        archival.ArchiveGateway(settings(tmp_path)).upload(
            frozen, media, progress=lambda _: None
        )
    # The gateway runs in a child process, so its errors are pickled.
    error = pickle.loads(pickle.dumps(raised.value))
    facts = failure_facts(error)
    assert facts["error_kind"] == kind and facts["error_phase"] == "item-create"
    assert facts["error_resource"] == re.sub(r"\S+@\S+", "<redacted-email>", resource)
    assert retryable_error(error) is (kind == "rate_limit")
    assert f"resource={facts['error_resource']}" in _error_text(error)
    assert "owner@example.com" not in _error_text(error)
    store.close()


def test_refused_upload_is_held_once_and_leaves_the_gate_to_other_uploads(
    tmp_path: Path, clock: list[datetime]
) -> None:
    assert incident_category(SPAM_REFUSED, "SlowDown") == "item-specific"
    store = StateStore(tmp_path / "saga.sqlite")
    video_id = ready(store, tmp_path, "SpamVideo01", size=4)
    paced(store, clock[0], write_interval_seconds=60.0)
    gateway = FakeGateway()
    identifier = saved(store, video_id).ia_identifier
    assert identifier is not None
    gateway.upload_error = refused(identifier)
    operation = processor(store, tmp_path, gateway)
    messages: list[str] = []
    handler = logger.add(messages.append, level="WARNING", format="{level}|{message}")
    try:
        work = upload(store, clock[0])
        assert work is not None and work.archive_probe_token
        operation.process(work)
    finally:
        logger.remove(handler)
    row = saved(store, video_id)
    assert row.status == "operator_action" and row.error_kind == SPAM_REFUSED
    assert row.claimed_at is None and row.retry_at is None
    assert row.media_path and Path(row.media_path).is_file()
    assert len(messages) == 1 and messages[0].startswith("ERROR|")
    assert "appears to be spam" in messages[0] and "info@archive.org" in messages[0]
    assert f"retry-refused {identifier}" in messages[0]
    state = gate(store)
    assert state.failures == 1 and state.probe_token is None
    assert state.retry_at is not None
    assert _as_utc(state.retry_at) == clock[0] + timedelta(seconds=60)
    health = store.transfer_health(stall_timeout=900, now=clock[0])
    assert [item["video_id"] for item in health["spam_refused"]] == [video_id]
    assert "appears to be spam" in health["spam_refused"][0]["error_resource"]
    # It is never sent again by itself, and another upload takes the next probe.
    clock[0] += timedelta(days=30)
    assert upload(store, clock[0]) is None
    other = ready(store, tmp_path, "GoodVideo01")
    gateway.upload_error = None
    work = upload(store, clock[0])
    assert work is not None and work.video.id == other
    operation.process(work)
    assert saved(store, other).media_uploaded_at and gate(store).failures == 0
    store.close()


@pytest.mark.parametrize(
    "phase,multipart,status",
    [
        ("item-create", None, "upload"),
        ("multipart-part", "{}", "upload"),
        ("file-upload", None, "reconcile_upload"),
    ],
)
def test_retry_only_skips_reconciliation_when_nothing_is_uncertain(
    tmp_path: Path, phase: str, multipart: str | None, status: str
) -> None:
    store = StateStore(tmp_path / "saga.sqlite")
    video_id = ready(
        store,
        tmp_path,
        "SpamVideo01",
        status="operator_action",
        error_kind=SPAM_REFUSED,
        error_phase=phase,
        multipart_state=multipart,
        upload_started_at=utcnow(),
    )
    assert store.retry_refused_uploads(["Unrelated01"]) == []
    assert store.retry_refused_uploads([video_id]) == [
        saved(store, video_id).ia_identifier
    ]
    row = saved(store, video_id)
    assert row.status == status
    # A refused creation proves that the item still has to be created.
    assert _creates_item(row) is (phase == "item-create")
    if status == "reconcile_upload":
        assert job(store, video_id).status == "pending"
    assert store.retry_refused_uploads() == []
    store.close()


def test_retry_command_queues_named_or_all_refused_uploads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in (
        "SAGA_DATA_PATH",
        "INTERNET_ARCHIVE_EMAIL",
        "INTERNET_ARCHIVE_PASSWORD",
    ):
        monkeypatch.delenv(name, raising=False)
    write_env(tmp_path)
    store = StateStore(tmp_path / "data" / "saga.sqlite")
    held: dict[str, Any] = {
        "status": "operator_action",
        "error_kind": SPAM_REFUSED,
        "error_phase": "item-create",
    }
    first, second = (
        ready(store, tmp_path, name, **held) for name in ("SpamVideo01", "SpamVideo02")
    )
    unrelated = ready(store, tmp_path, "Conflict001", status="operator_action")
    store.close()
    output: list[str] = []
    for arguments, code in (([first], 0), ([first], 1), (["--all"], 0)):
        assert (
            maintenance.run_command(
                tmp_path, ["retry-refused", *arguments], output.append
            )
            == code
        )
    assert output[0].startswith("Queued a new upload for ")
    assert output[1] == "No refused uploads matched"
    store = StateStore(tmp_path / "data" / "saga.sqlite")
    assert saved(store, first).status == saved(store, second).status == "upload"
    assert saved(store, unrelated).status == "operator_action"
    store.close()
    with pytest.raises(SystemExit):
        maintenance.run_command(tmp_path, ["retry-refused"], output.append)


def test_other_refusals_stay_throttling_and_log_the_archive_detail(
    tmp_path: Path, clock: list[datetime]
) -> None:
    store = StateStore(tmp_path / "saga.sqlite")
    video_id = ready(
        store,
        tmp_path,
        "Throttled01",
        item_throttle_steps=1,
        item_slowdown_at=clock[0] - timedelta(hours=1),
    )
    gateway = FakeGateway()
    gateway.upload_error = InternetArchiveUploadError(
        InternetArchiveUploadResult("item", ()),
        RateLimitError(
            "slow",
            status_code=503,
            service_code="SlowDown",
            service_resource="A new reason",
            request_phase="item-create",
        ),
    )
    messages: list[str] = []
    handler = logger.add(messages.append, level="WARNING", format="{message}")
    try:
        work = upload(store, clock[0])
        assert work is not None
        processor(store, tmp_path, gateway).process(work)
    finally:
        logger.remove(handler)
    row = saved(store, video_id)
    assert row.status == "upload" and row.error_resource == "A new reason"
    assert any("Archive detail: A new reason" in message for message in messages)
    diagnostics = store.transfer_health(stall_timeout=900, now=clock[0])
    assert "A new reason" in json.dumps(diagnostics["archive_diagnostics"])
    assert diagnostics["spam_refused"] == []
    store.close()
