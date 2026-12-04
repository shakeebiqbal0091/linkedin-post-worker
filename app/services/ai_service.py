
from openai import AsyncOpenAI
from openai.types.shared_params.response_format_json_schema import (
    ResponseFormatJSONSchema,
)

from app.config import get_settings


class AIService:

    def __init__(self):
        settings = get_settings()

        self.client = AsyncOpenAI(
            api_key=settings.groq_api_key,
            base_url=settings.groq_base_url,
        )

        self.prompt_guard_model = settings.groq_model
        self.generation_model = settings.groq_generation_model

    async def generate_response(
        self,
        system_prompt: str,
        user_prompt: str,
        response_format: ResponseFormatJSONSchema | None = None,
        temperature: float = 0.2,
    ) -> str:
        response = await self.client.chat.completions.create(
            model=self.generation_model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            temperature=0.2,
            max_tokens=2048,
            response_format=response_format,
        )

        content = response.choices[0].message.content
        if not content:
            raise ValueError("Groq returned an empty generated response")

        return content.strip()

    async def classify_prompt(self, prompt: str) -> float:
        response = await self.client.chat.completions.create(
            model=self.prompt_guard_model,
            messages=[
                {
                    "role": "user",
                    "content": prompt,
                }
            ],
            temperature=0,
            max_tokens=32,
        )

        content = response.choices[0].message.content

        if not content:
            raise ValueError("Groq returned an empty classification score")

        try:
            score = float(content.strip())
        except ValueError as exc:
            raise ValueError(
                f"Groq returned an invalid classification score: {content!r}"
            ) from exc

        if not 0 <= score <= 1:
            raise ValueError(
                f"Groq classification score must be between 0 and 1, got {score}"
            )

        return score
