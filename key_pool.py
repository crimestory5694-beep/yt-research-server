"""
Multi-key rotation pool, shared by main.py (YouTube, TranscriptAPI, Supadata)
and research.py (Gemini, Groq, Serper, Tavily, Google CSE).

Why: Meer runs a heavy multi-channel operation and hits free-tier quotas
constantly. Instead of one key per provider (which just dies for the rest of
the day the moment it's exhausted), each provider now collects keys from
BOTH of these — mix and match freely, whichever is easier on Render's UI:

  1. A comma-separated list in the base env var:
       GEMINI_API_KEY=key1,key2,key3
  2. Separate NUMBERED env vars sharing the same base name:
       GEMINI_API_KEY=key1
       GEMINI_API_KEY1=key2
       GEMINI_API_KEY2=key3
     (suffix with or without an underscore both work: GEMINI_API_KEY_2 is
     also recognized.)

All discovered keys for a provider are merged into one pool, and it rotates
to the next live key whenever one reports quota-exceeded/rate-limited,
instead of failing the whole request.

Honest limitation: cooldown state is in-memory, per-process. On Render it
resets on every restart/redeploy (same ephemeral-process caveat as
observations.py) — it's a same-process rotation helper, not a durable
quota tracker across deploys.
"""

from __future__ import annotations

import os
import re
import time
import threading
from typing import Optional


class KeyPool:
    def __init__(self, name: str, env_var: str):
        self.name = name
        self.env_var = env_var
        self._keys = self._discover_keys(env_var)
        self._cooldowns: dict[str, float] = {}  # key -> unix timestamp until which it's skipped
        self._idx = 0
        self._lock = threading.Lock()

    @staticmethod
    def _discover_keys(env_var: str) -> list[str]:
        """Collects keys from the base var (comma-separated) AND any
        numbered sibling vars (GEMINI_API_KEY1, GEMINI_API_KEY2, ...,
        GEMINI_API_KEY_2, ...), in a stable order, deduped."""
        pattern = re.compile(rf"^{re.escape(env_var)}(?:_?\d+)?$")
        found: list[str] = []
        matching_vars = sorted(
            (k for k in os.environ if pattern.match(k)),
            key=lambda k: (k != env_var, k),  # base var first, then numbered ones in name order
        )
        for var_name in matching_vars:
            raw = os.environ.get(var_name, "")
            for part in raw.replace(";", ",").split(","):
                part = part.strip()
                if part and part not in found:
                    found.append(part)
        return found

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
