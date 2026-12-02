"""Two small LLM clients that return one JSON object matching a JSON Schema.

Selected with environment variables (see `create_llm_client`):
  LLM_PROVIDER = disabled (default) | anthropic | openai_compatible
  LLM_MODEL    = model identifier, e.g. claude-opus-5-5 or qwen2.5-coder:3b
  LLM_BASE_URL = endpoint for openai_compatible, e.g. http://ollama:11434/v1
  LLM_API_KEY  = optional key for openai_compatible (the Anthropic SDK reads ANTHROPIC_API_KEY)
  LLM_MAX_TOKENS = optional output limit for openai_compatible (default 1024). Models that
                   always think (e.g. Gemini 3.x) need more, since reasoning counts toward it.

Neither client logs prompts, responses or credentials. Errors carry a stable code and a
message that never includes the provider's response body.
"""

import os
from dataclasses import dataclass, field
from typing import Protocol

import httpx

# Upper bound on generated tokens. The Anthropic client needs room for adaptive thinking,
# which counts toward max_tokens, on top of the small JSON plan itself.
OPENAI_COMPATIBLE_MAX_TOKENS = 1_024
ANTHROPIC_MAX_TOKENS = 8_000


class LlmError(Exception):
    def __init__(self, code: str, message: str, status: int):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


class LlmClient(Protocol):
    provider: str
    model: str

    def generate_json(self, system_prompt: str, user_message: str, json_schema: dict, timeout_s: float) -> str:
        """Return the model's JSON text. Raise LlmError on timeout, unavailability or refusal."""


@dataclass
class OpenAICompatibleClient:
    """Chat Completions API with JSON-Schema structured output (Ollama, other compatible hosts)."""

    base_url: str
    model: str
    api_key: str | None = None
    max_tokens: int = OPENAI_COMPATIBLE_MAX_TOKENS
    provider: str = "openai_compatible"
    # Token usage of every completed call (counts only, never content), for reporting.
    usage_records: list[dict] = field(default_factory=list)

    def generate_json(self, system_prompt: str, user_message: str, json_schema: dict, timeout_s: float) -> str:
        request_body = {
            "model": self.model,
            "messages": [{"role": "system", "content": system_prompt},
                         {"role": "user", "content": user_message}],
            "response_format": {"type": "json_schema",
                                "json_schema": {"name": "query_plan", "strict": True, "schema": json_schema}},
            "max_tokens": self.max_tokens,
            "temperature": 0,
        }
        headers = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}
        try:
            response = httpx.post(f"{self.base_url.rstrip('/')}/chat/completions",
                                  json=request_body, headers=headers, timeout=timeout_s)
        except httpx.TimeoutException:
            raise LlmError("llm_timeout", "the model did not respond in time", 504) from None
        except httpx.HTTPError:
            raise LlmError("llm_unavailable", "the model endpoint is not reachable", 503) from None
        if response.status_code == 429:
            raise LlmError("llm_rate_limited", "the model endpoint is rate limiting requests (HTTP 429, quota)", 503)
        if response.status_code >= 400:
            raise LlmError("llm_unavailable", f"the model endpoint returned HTTP {response.status_code}", 503)
        try:
            response_body = response.json()
            usage = response_body.get("usage") or {}
            self.usage_records.append({
                "served_by": response_body.get("model") or self.model,
                "input_tokens": usage.get("prompt_tokens", 0),
                "output_tokens": usage.get("completion_tokens", 0),
                "cache_creation_input_tokens": 0,
                "cache_read_input_tokens": 0,
            })
            return response_body["choices"][0]["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError, AttributeError):
            raise LlmError("invalid_model_output", "the model response had no message content", 422) from None


class AnthropicClient:
    """Claude through the official Anthropic SDK, with native structured outputs."""

    provider = "anthropic"

    def __init__(self, model: str):
        from anthropic import Anthropic  # imported only when this provider is configured

        self.model = model
        # No SDK retries: the API enforces one overall deadline per question.
        self._client = Anthropic(max_retries=0)
        # Token usage of every completed call (counts only, never content), for cost reporting.
        self.usage_records: list[dict] = []

    def generate_json(self, system_prompt: str, user_message: str, json_schema: dict, timeout_s: float) -> str:
        import anthropic

        try:
            message = self._client.beta.messages.create(
                model=self.model,
                max_tokens=ANTHROPIC_MAX_TOKENS,
                # The system prompt (schema + rules) is identical for every question: cache it.
                system=[{"type": "text", "text": system_prompt, "cache_control": {"type": "ephemeral"}}],
                messages=[{"role": "user", "content": user_message}],
                output_config={"effort": "medium", "format": {"type": "json_schema", "schema": json_schema}},
                # On a safety decline, the API retries on a fallback model within the same call.
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",
                timeout=timeout_s,
            )
        except anthropic.APITimeoutError:
            raise LlmError("llm_timeout", "the model did not respond in time", 504) from None
        except anthropic.APIConnectionError:
            raise LlmError("llm_unavailable", "the model API is not reachable", 503) from None
        except anthropic.AuthenticationError:
            raise LlmError("llm_unavailable", "the model API rejected the credentials", 503) from None
        except anthropic.RateLimitError:
            raise LlmError("llm_rate_limited", "the model API is rate limiting requests (quota)", 503) from None
        except anthropic.APIStatusError as error:
            raise LlmError("llm_unavailable", f"the model API returned HTTP {error.status_code}", 503) from None

        usage = message.usage
        self.usage_records.append({
            "served_by": message.model,
            "input_tokens": usage.input_tokens,
            "output_tokens": usage.output_tokens,
            "cache_creation_input_tokens": usage.cache_creation_input_tokens or 0,
            "cache_read_input_tokens": usage.cache_read_input_tokens or 0,
        })
        if message.stop_reason == "refusal":
            raise LlmError("llm_refused", "the model declined this request", 422)
        if message.stop_reason == "max_tokens":
            raise LlmError("invalid_model_output", "the model output was truncated", 422)
        for block in message.content:
            if block.type == "text":
                return block.text
        raise LlmError("invalid_model_output", "the model returned no text", 422)


def create_llm_client() -> LlmClient | None:
    """The configured client, or None when the natural-language layer is disabled."""
    provider = os.environ.get("LLM_PROVIDER", "disabled")
    model = os.environ.get("LLM_MODEL", "")
    if provider == "disabled":
        return None
    if not model:
        raise ValueError("LLM_MODEL must be set when LLM_PROVIDER is enabled")
    if provider == "anthropic":
        return AnthropicClient(model)
    if provider == "openai_compatible":
        base_url = os.environ.get("LLM_BASE_URL")
        if not base_url:
            raise ValueError("LLM_BASE_URL must be set for the openai_compatible provider")
        max_tokens = int(os.environ.get("LLM_MAX_TOKENS", OPENAI_COMPATIBLE_MAX_TOKENS))
        return OpenAICompatibleClient(base_url=base_url, model=model, api_key=os.environ.get("LLM_API_KEY"),
                                      max_tokens=max_tokens)
    raise ValueError(f"unknown LLM_PROVIDER {provider!r}")
