from dataclasses import dataclass
from typing import Literal

from app.services.ai_service import AIService


MALICIOUS_SCORE_THRESHOLD = 0.5


@dataclass(frozen=True)
class PromptClassification:
    score: float
    label: Literal["benign", "malicious"]


class PromptGuard:

    def __init__(self):
        self.ai_service = AIService()

    async def classify_prompt(self, prompt: str) -> PromptClassification:
        score = await self.ai_service.classify_prompt(prompt)
        label = "malicious" if score >= MALICIOUS_SCORE_THRESHOLD else "benign"
        return PromptClassification(score=score, label=label)
