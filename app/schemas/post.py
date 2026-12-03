
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class LinkedInPost(BaseModel):
    title: str = Field(
        min_length=5,
        max_length=100,
        description="Internal title for the post",
    )

    topic: str = Field(
        min_length=2,
        max_length=100,
    )

    content: str = Field(
        min_length=100,
        max_length=3000,
        description="Main LinkedIn post content",
    )

    hashtags: list[str] = Field(
        default_factory=list,
        max_length=8,
    )

    content_type: Literal[
        "educational",
        "personal_story",
        "tutorial",
        "opinion",
        "industry_insight",
    ]

    call_to_action: str = Field(
        min_length=5,
        max_length=300,
    )

    created_at: datetime = Field(
        default_factory=datetime.now
    )


def linkedin_post_response_schema() -> dict[str, object]:
    schema = LinkedInPost.model_json_schema()
    properties = schema["properties"]
    properties.pop("created_at")

    for property_schema in properties.values():
        property_schema.pop("title", None)
        property_schema.pop("description", None)
        property_schema.pop("minLength", None)
        property_schema.pop("maxLength", None)
        property_schema.pop("maxItems", None)

    schema.pop("title", None)
    schema["required"] = list(properties)
    schema["additionalProperties"] = False
    return schema
