# -*- coding: utf-8 -*-
"""Unit tests verifying GENERATION_BACKEND_TIMEOUT_SECONDS is propagated to native LLM transport."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.agent.llm_adapter import LLMToolAdapter
from src.analyzer import GeminiAnalyzer
from src.config import Config


def test_analyzer_native_router_initialized_with_config(monkeypatch):
    """Verify GeminiAnalyzer passes config into create_router for native transport."""
    monkeypatch.setenv("GENERATION_BACKEND_TIMEOUT_SECONDS", "45")
    monkeypatch.setenv("LITELLM_MODEL", "gemini/gemini-3.7-flash")
    monkeypatch.setenv("GEMINI_API_KEY", "dummy-key-1,dummy-key-2")

    config = Config._load_from_env()
    assert config.generation_backend_timeout_seconds == 45

    with patch("src.analyzer.create_router") as mock_create_router:
        mock_create_router.return_value = MagicMock()
        GeminiAnalyzer(config=config)

        assert mock_create_router.call_args is not None
        assert mock_create_router.call_args.kwargs.get("config") is config


def test_analyzer_call_litellm_includes_timeout(monkeypatch):
    """Verify GeminiAnalyzer._call_litellm_impl passes timeout into dispatch_completion."""
    monkeypatch.setenv("GENERATION_BACKEND_TIMEOUT_SECONDS", "75")
    monkeypatch.setenv("LITELLM_MODEL", "gemini/gemini-3.7-flash")
    monkeypatch.setenv("GEMINI_API_KEY", "dummy-key")

    config = Config._load_from_env()

    with patch("src.analyzer.dispatch_completion") as mock_dispatch:
        mock_response = MagicMock()
        mock_response.choices = [SimpleNamespace(message=SimpleNamespace(content="test response"))]
        mock_response.usage = SimpleNamespace(prompt_tokens=10, completion_tokens=20, total_tokens=30)
        mock_dispatch.return_value = mock_response

        analyzer = GeminiAnalyzer(config=config)

        res = analyzer.generate_text("test prompt")
        assert res == "test response"

        assert mock_dispatch.call_args is not None
        call_kwargs = mock_dispatch.call_args.kwargs
        assert call_kwargs.get("timeout") == 75.0


def test_llm_adapter_timeout_propagation(monkeypatch):
    """Verify LLMToolAdapter passes default timeout into dispatch_completion."""
    monkeypatch.setenv("GENERATION_BACKEND_TIMEOUT_SECONDS", "50")
    monkeypatch.setenv("AGENT_LITELLM_MODEL", "gemini/gemini-3.7-flash")
    monkeypatch.setenv("GEMINI_API_KEY", "dummy-key")

    config = Config._load_from_env()

    with patch("src.agent.llm_adapter.dispatch_completion") as mock_dispatch:
        mock_response = MagicMock()
        mock_response.choices = [SimpleNamespace(message=SimpleNamespace(content="agent response", tool_calls=None))]
        mock_response.usage = SimpleNamespace(prompt_tokens=10, completion_tokens=20, total_tokens=30)
        mock_dispatch.return_value = mock_response

        adapter = LLMToolAdapter(config=config)

        resp = adapter.call_text([{"role": "user", "content": "hello"}])
        assert resp.content == "agent response"

        assert mock_dispatch.call_args is not None
        call_kwargs = mock_dispatch.call_args.kwargs
        assert call_kwargs.get("timeout") == 50.0
