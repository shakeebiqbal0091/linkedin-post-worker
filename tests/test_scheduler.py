from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

import app.services.scheduler as sched
from app.agents.content_worker import CONTENT_TOPICS


@pytest.fixture(autouse=True)
def fake_settings(monkeypatch):
    monkeypatch.setattr(
        sched,
        "get_settings",
        lambda: SimpleNamespace(
            publish_timezone="Asia/Karachi",
            publish_hour=10,
            publish_minute=0,
            publish_days="mon,wed,fri",
        ),
    )


def test_topic_rotation_covers_every_topic_without_repeats():
    tz = ZoneInfo("Asia/Karachi")
    # Mon/Wed/Fri of three consecutive weeks in 2026
    days = [5, 7, 9, 12, 14, 16, 19, 21, 23]
    topics = [sched.topic_for_slot(datetime(2026, 1, d, 10, tzinfo=tz)) for d in days]
    assert len(set(topics)) == min(len(days), len(CONTENT_TOPICS))


def test_consecutive_slots_get_different_topics():
    tz = ZoneInfo("Asia/Karachi")
    mon, wed, fri = (
        sched.topic_for_slot(datetime(2026, 1, d, 10, tzinfo=tz)) for d in (5, 7, 9)
    )
    assert len({mon, wed, fri}) == 3


def test_scheduler_registers_weekly_cron_job():
    scheduler = sched.build_scheduler(SimpleNamespace())
    job = scheduler.get_job(sched.SCHEDULE_JOB_ID)
    assert job is not None
    assert "mon,wed,fri" in str(job.trigger)