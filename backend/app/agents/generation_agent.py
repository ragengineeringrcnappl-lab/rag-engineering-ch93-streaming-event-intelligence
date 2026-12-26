"""Generation agent. Answers from the labelled passages using the configured answerer
(extractive offline, or an Azure OpenAI chat deployment through LangChain when FF_AZURE_CHAT_ENABLED)."""

from __future__ import annotations

from typing import Any


async def generate(answerer, question: str, passages: list[dict[str, Any]], max_output_tokens: int = 160) -> str:
    if not passages:
        return ""
    return await answerer.answer(question, passages, max_output_tokens)
