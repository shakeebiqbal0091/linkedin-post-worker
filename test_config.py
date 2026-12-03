
from app.config import get_settings

settings = get_settings()

print("Application:", settings.app_name)
print("Environment:", settings.app_env)
print("Prompt Guard Model:", settings.groq_model)
print("Generation Model:", settings.groq_generation_model)
print("Database:", settings.database_url)
print("Publishing Enabled:", settings.publishing_enabled)

print(
    "Groq Key Configured:",
    bool(settings.groq_api_key),
)
