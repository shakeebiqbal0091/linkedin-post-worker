import json
import logging
import re

from pydantic import ValidationError

from app.agents.prompt_guard import PromptGuard
from app.schemas.post import LinkedInPost, linkedin_post_response_schema
from app.services.ai_service import AIService

logger = logging.getLogger(__name__)

CONTENT_TOPICS = [
    "Artificial Intelligence",
    "Agentic AI",
    "Python Development",
    "AI Automation",
    "AI Workers",
    "Large Language Models",
    "Model Context Protocol (MCP)",
    "LangGraph",
    "Personal AI Learning Journey",
]

MAX_ATTEMPTS = 2

# The author is learning this stack, so first-person claims of shipped work
# or professional experience are fabrications. Prompts alone are not reliable
# enough, so this is enforced in code.
_FABRICATED_EXPERIENCE = re.compile(
    r"\b(?:I|we)(?:['’]ve| have)?\s+(?:just\s+)?"
    r"(?:built|created|developed|deployed|shipped|launched|implemented|"
    r"automated|reduced|saved|increased)\b"
    r"|\bin my (?:experience|work|job|role|company)\b"
    r"|\bat (?:my|our) (?:company|work|team|startup)\b"
    r"|\bmy (?:clients?|customers?|team)\b",
    re.IGNORECASE,
)

SYSTEM_PROMPT = """
You are a technical writer drafting LinkedIn posts for a UI/UX designer
who is learning AI development (Python, Agentic AI, AI Workers, MCP,
LangGraph, automation). The author is a learner, not a veteran practitioner.

TRUTHFULNESS (strict):
- NEVER claim the author built, shipped, deployed, automated or achieved
  anything. No "I built...", "we deployed...", "in my experience", no
  clients, teams, employers, metrics or results.
- For examples, use clearly hypothetical framing: "Imagine a worker that...",
  "For example, an AI Worker could...".
- First person is allowed ONLY for learning and curiosity: "I'm learning...",
  "Something that clicked for me...", "I'm still figuring out...".

STYLE:
- Plain, natural, professional English. Short paragraphs.
- Open with a concrete, specific hook. No hype ("replace a whole team",
  "game-changer", "revolutionary").
- Teach exactly one idea clearly.
- Do not use em dashes or special hyphen characters. Use commas or periods.
- The "content" field must contain ONLY the post body. Do NOT put the call
  to action or hashtags inside it. They are added separately.
- call_to_action: one short question inviting discussion.
- hashtags: 3 to 5, each directly about the post topic.

IMPORTANT:
Return ONLY valid JSON. Do not wrap it in Markdown code blocks.

Required JSON fields:
title, topic, content, hashtags, content_type, call_to_action.

content_type must be exactly one of:
educational, personal_story, tutorial, opinion, industry_insight.
"""

USER_PROMPT = """
Write one original LinkedIn post about:

Topic: {topic}

Requirements:
1. Specific, non-generic opening hook.
2. Explain one useful concept accurately.
3. Include a short hypothetical example.
4. Roughly 120 to 200 words.
5. No claims of personal projects or results.

Return the required JSON structure.
"""


class LinkedInContentWorker:

    def __init__(self):
        self.ai_service = AIService()
        self.prompt_guard = PromptGuard()

    @staticmethod
    def _rule_violations(post: LinkedInPost) -> list[str]:
        problems = []
        match = _FABRICATED_EXPERIENCE.search(post.content)
        if match:
            problems.append(
                f"it claims personal experience or shipped work ({match.group(0)!r})"
            )
        if post.call_to_action.strip().lower() in post.content.lower():
            problems.append("the call to action is repeated inside the content")
        return problems

    async def generate_post(
        self,
        topic: str | None = None,
        *,
        feedback: list[str] | None = None,
        recent_hooks: list[str] | None = None,
        temperature: float = 0.2,
    ) -> LinkedInPost:
        selected_topic = topic or CONTENT_TOPICS[0]
        classification = await self.prompt_guard.classify_prompt(selected_topic)
        if classification.label == "malicious":
            raise ValueError(
                "The requested topic was flagged as a malicious prompt."
            )

        user_prompt = USER_PROMPT.format(topic=selected_topic)
        problems: list[str] = []

        for attempt in range(1, MAX_ATTEMPTS + 1):
            raw_response = await self.ai_service.generate_response(
                system_prompt=SYSTEM_PROMPT,
                user_prompt=user_prompt,
                response_format={
                    "type": "json_schema",
                    "json_schema": {
                        "name": "linkedin_post",
                        "strict": True,
                        "schema": linkedin_post_response_schema(),
                    },
                },
            )

            try:
                post = LinkedInPost.model_validate(json.loads(raw_response))
            except (json.JSONDecodeError, ValidationError) as exc:
                raise ValueError(
                    f"AI generated invalid post data: {exc}"
                ) from exc

            problems = self._rule_violations(post)
            if not problems:
                return post

            logger.warning(
                "Draft rejected (attempt %d/%d): %s",
                attempt, MAX_ATTEMPTS, "; ".join(problems),
            )
            user_prompt += (
                "\n\nYour previous draft was rejected because "
                + "; ".join(problems)
                + ". Rewrite it and fix this."
            )

        raise ValueError(
            "Generated post kept violating content rules: " + "; ".join(problems)
        )