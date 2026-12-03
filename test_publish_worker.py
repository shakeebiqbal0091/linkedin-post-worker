import asyncio
import logging

from app.agents.publishing_worker import PublishingWorker

logging.basicConfig(level=logging.INFO)


async def main():
    job = await PublishingWorker().run_once(
        idempotency_key="manual-smoke-test", topic="What is an AI Worker?"
    )
    print(job.status, job.error_code, job.linkedin_post_id)
    print("\n" + job.content)


asyncio.run(main())