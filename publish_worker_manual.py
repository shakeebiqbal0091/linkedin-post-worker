import asyncio
import logging

from app.agents.publishing_worker import PublishingWorker


async def main():
    logging.basicConfig(level=logging.INFO)
    job = await PublishingWorker().run_once(
        idempotency_key="manual-smoke-test", topic="What is an AI Worker?"
    )
    print(job.status, job.error_code, job.linkedin_post_id)
    print("\n" + job.content)


if __name__ == "__main__":
    asyncio.run(main())