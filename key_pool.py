"""
Multi-key rotation pool, shared by main.py (YouTube, TranscriptAPI, Supadata)
and research.py (Gemini, Groq, Serper, Tavily, Google CSE).

Why: Meer runs a heavy multi-channel operation and hits free-tier quotas
constantly. Instead of one key per provider (which just dies for the rest of
the day the moment it's exhausted), each provider now accepts a
COMMA-SEPARATED LIST of keys in the same env var, e.g.:

    GEMINI_API_KEY=key1,key2,key3

and this pool rotates to the next live key whenever one reports
quota-exceeded / rate-limited, instead of failing the whole request.

Honest limitation: cooldown state is in-memory, per-process. On Render it
resets on every restart/redeploy (same ephemeral-process caveat as
observations.py) — it's a same-process rotation helper, not a durable
quota tracker across deploys.
"""

from __future__ import annotations

import os
import time
import threading
from typing import Optional


class KeyPool:
    def __init__(self, name: str, env_var: str):
        self.name = name
        self.env_var = env_var
        raw = os.environ.get(env_var, "")
        self._keys = [k.strip() for k in raw.replace(";", ",").split(",") if k.strip()]
        self._cooldowns: dict[str, float] = {}  # key -> unix timestamp until which it's skipped
        self._idx = 0
        self._lock = threading.Lock()

    def configured(self) -> bool:
        return len(self._keys) > 0

    def count(self) -> int:
        return len(self._keys)

    def _live_keys(self) -> list[str]:
        now = time.time()
        return [k for k in self._keys if self._cooldowns.get(k, 0) <= now]

    def get(self) -> Optional[str]:
        """Round-robin over keys not currently in cooldown. None if every
        configured key is cooling down, or none are configured."""
        with self._lock:
            live = self._live_keys()
            if not live:
                return None
            self._idx = (self._idx + 1) % len(live)
            return live[self._idx % len(live)]

    def all_for_retry(self) -> list[str]:
        """Every currently-live key, in rotation order, for a caller that
        wants to try several keys within one logical request."""
        with self._lock:
            live = self._live_keys()
            if not live:
                return []
            start = self._idx % len(live)
            return live[start:] + live[:start]

    def mark_exhausted(self, key: str, cooldown_seconds: int = 21600) -> None:
        """Daily-quota-style exhaustion. Default 6h — conservative since most
        providers here reset at midnight (Pacific or UTC), and we'd rather
        under- than over-trust a key that might still be dead."""
        with self._lock:
            self._cooldowns[key] = time.time() + cooldown_seconds

    def mark_rate_limited(self, key: str, cooldown_seconds: int = 60) -> None:
        """Short per-minute rate limit, not a daily quota."""
        with self._lock:
            self._cooldowns[key] = time.time() + cooldown_seconds

    def status(self) -> dict:
        now = time.time()
        return {
            "provider": self.name,
            "env_var": self.env_var,
            "configured_keys": len(self._keys),
            "live_keys": len(self._live_keys()),
            "keys": [
                {
                    "key_suffix": f"...{k[-4:]}" if len(k) > 4 else "...",
                    "cooling_down": self._cooldowns.get(k, 0) > now,
                    "cooldown_seconds_remaining": max(0, int(self._cooldowns.get(k, 0) - now)),
                }
                for k in self._keys
            ],
        }


# One pool per provider, shared across the app.
YOUTUBE_KEYS = KeyPool("youtube", "YOUTUBE_API_KEY")
TRANSCRIPT_API_KEYS = KeyPool("transcriptapi.com", "TRANSCRIPT_API_KEY")
SUPADATA_KEYS = KeyPool("supadata.ai", "SUPADATA_API_KEY")
GEMINI_KEYS = KeyPool("gemini", "GEMINI_API_KEY")
GROQ_KEYS = KeyPool("groq", "GROQ_API_KEY")
SERPER_KEYS = KeyPool("serper", "SERPER_API_KEY")
TAVILY_KEYS = KeyPool("tavily", "TAVILY_API_KEY")
GOOGLE_CSE_KEYS = KeyPool("google_cse", "GOOGLE_API_KEY")


def all_pools() -> list[KeyPool]:
    return [YOUTUBE_KEYS, TRANSCRIPT_API_KEYS, SUPADATA_KEYS, GEMINI_KEYS, GROQ_KEYS, SERPER_KEYS, TAVILY_KEYS, GOOGLE_CSE_KEYS]
