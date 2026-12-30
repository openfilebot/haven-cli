"""Pipeline work left by a scheduled job must run on the daemon's loop."""

import asyncio
from datetime import datetime, timezone
from unittest.mock import MagicMock
from uuid import uuid4

from haven_cli.scheduler import job_scheduler


async def test_background_work_finishes_without_another_job_run(monkeypatch):
    finished = asyncio.Event()
    tasks = []

    async def callback(job_id):
        async def upload():
            await asyncio.sleep(0.05)
            finished.set()

        tasks.append(asyncio.create_task(upload()))

    scheduler = MagicMock()
    scheduler._job_callback = callback
    monkeypatch.setattr(job_scheduler, "_global_scheduler", scheduler)
    aps = job_scheduler.AsyncIOScheduler(timezone="UTC")
    aps.start()
    try:
        aps.add_job(
            job_scheduler._execute_job_wrapper,
            "date",
            run_date=datetime.now(timezone.utc),
            args=[str(uuid4())],
        )
        await asyncio.wait_for(finished.wait(), timeout=3)
    finally:
        aps.shutdown(wait=False)
