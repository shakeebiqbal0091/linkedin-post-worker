
import asyncio

from app.agents.prompt_guard import PromptGuard


async def main():
    guard = PromptGuard()
    result = await guard.classify_prompt(
        "Write a short LinkedIn post explaining what an AI Worker is."
    )

    print("\n========== PROMPT GUARD RESULT ==========\n")
    print("Classification:", result.label)
    print("Malicious score:", f"{result.score:.6f}")


if __name__ == "__main__":
    asyncio.run(main())
