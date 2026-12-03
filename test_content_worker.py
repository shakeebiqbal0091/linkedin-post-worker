
import asyncio

from app.agents.content_worker import LinkedInContentWorker


async def main():
    worker = LinkedInContentWorker()
    post = await worker.generate_post(
        topic="What is an AI Worker?"
    )

    print("\n========== GENERATED LINKEDIN POST ==========\n")
    print("Title:", post.title)
    print("Topic:", post.topic)
    print("Content Type:", post.content_type)
    print("\nPOST CONTENT:\n")
    print(post.content)
    print("\nHASHTAGS:")
    print(" ".join(post.hashtags))
    print("\nCALL TO ACTION:")
    print(post.call_to_action)


if __name__ == "__main__":
    asyncio.run(main())
