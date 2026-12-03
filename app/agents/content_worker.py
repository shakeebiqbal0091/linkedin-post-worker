import json

from pydantic import ValidationError

from app.agents.prompt_guard import PromptGuard
from app.schemas.post import LinkedInPost, linkedin_post_response_schema
from app.services.ai_service import AIService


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


class LinkedInContentWorker:

    def __init__(self):
        self.ai_service = AIService()
        self.prompt_guard = PromptGuard()

    async def generate_post(
        self,
        topic: str | None = None,
    ) -> LinkedInPost:
        selected_topic = topic or CONTENT_TOPICS[0]
        classification = await self.prompt_guard.classify_prompt(selected_topic)
        if classification.label == "malicious":
            raise ValueError(
                "The requested topic was flagged as a malicious prompt."
            )

        system_prompt = """
You are a professional LinkedIn content strategist
and technical writer.

Your job is to create valuable, engaging LinkedIn posts.

AUTHOR PROFILE:
The author is a UI/UX designer transitioning into
AI development and learning Python, Agentic AI,
AI Workers, MCP, LangGraph and automation.

WRITING STYLE:
- Sound natural and human.
- Use simple professional English.
- Share practical knowledge.
- Use short paragraphs.
- Avoid generic motivational statements.
- Avoid exaggerated claims.
- Do not invent personal experiences.
- Do not pretend the author has professional
  experience with technologies they are learning.
- Include a strong opening hook.
- Include a meaningful conclusion.
- Use relevant hashtags, maximum 8.

IMPORTANT:
Return ONLY valid JSON.
Do not wrap the JSON in Markdown code blocks.

Required JSON fields:
title, topic, content, hashtags,
content_type, call_to_action.

content_type must be exactly one of:
educational, personal_story, tutorial, opinion,
industry_insight.
"""
        user_prompt = f"""
Create one original LinkedIn post about:

Topic: {selected_topic}

The post should:
1. Start with an engaging hook.
2. Explain one useful concept or insight.
3. Include a practical example when appropriate.
4. Sound like a genuine developer sharing knowledge.
5. Encourage meaningful discussion.
6. Avoid repeating generic AI content.

Return the required JSON structure.
"""

        raw_response = await self.ai_service.generate_response(
            system_prompt=system_prompt,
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
            data = json.loads(raw_response)
            return LinkedInPost.model_validate(data)
        except (json.JSONDecodeError, ValidationError) as exc:
            raise ValueError(
                f"AI generated invalid post data: {exc}"
            ) from exc
