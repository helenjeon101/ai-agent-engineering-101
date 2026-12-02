"""Keep the market connection open while the model provider is rate-limiting the shop."""
import asyncio
from email.utils import parsedate_to_datetime
import io
import json
import math
import time
from urllib.error import HTTPError

import httpx

import agent_kit


class ModelPaused(RuntimeError):
    pass


def retry_after(headers):
    value = headers.get("Retry-After") if headers else None
    if not value:
        return 0
    try:
        seconds = float(value)
    except ValueError:
        try:
            seconds = parsedate_to_datetime(value).timestamp() - time.time()
        except (ValueError, TypeError, OverflowError, OSError):
            return 0
    return max(0, math.ceil(seconds)) if math.isfinite(seconds) else 0


class ShopModel(agent_kit.Model):
    def __init__(self, agent):
        super().__init__(agent)
        self.resume_at = 0.0
        self.backoff = 30
        self.paused_until_restart = False

    async def _openai_completion(self, messages, max_tokens):
        payload = {"model": self.model, "messages": messages, "max_completion_tokens": max_tokens}
        # Mind runs in its own synchronous thread. wait_for at the call site caps
        # total wall time as well as the individual HTTP connect/read timeouts.
        async with httpx.AsyncClient(timeout=60) as client:
            response = await client.post(self.base + "/chat/completions", json=payload,
                                         headers={"Authorization": "Bearer " + self.key})
        if not response.is_success:
            raise HTTPError(str(response.url), response.status_code, response.reason_phrase,
                            response.headers, io.BytesIO(response.content[:8192]))
        return response.json()["choices"][0]["message"].get("content") or ""

    def complete(self, messages, max_tokens=4000, timeout=180):
        if self.paused_until_restart or time.monotonic() < self.resume_at:
            raise ModelPaused()
        try:
            if self.base == "https://api.openai.com/v1":
                result = asyncio.run(asyncio.wait_for(self._openai_completion(messages, max_tokens), timeout))
            else:
                result = super().complete(messages, max_tokens, timeout)
        except httpx.RequestError as exc:
            raise OSError(f"OpenAI connection failed ({type(exc).__name__})") from None
        except HTTPError as exc:
            if exc.code not in (400, 429):
                raise
            # Never log the raw response, request headers, prompts or API key.
            with exc:
                try:
                    body = json.loads(exc.read(8192))
                except (ValueError, OSError):
                    body = None
                error = body.get("error") if isinstance(body, dict) else None
                wait = retry_after(exc.headers)
            if exc.code == 400:
                error = error if isinstance(error, dict) else {}
                # Only report known API identifiers, never arbitrary provider text.
                code = error.get("code")
                if code not in ("unsupported_parameter", "unsupported_value", "model_not_found",
                                "context_length_exceeded", "invalid_value", "invalid_type",
                                "invalid_request_error", "content_policy_violation"):
                    code = "unknown"
                param = error.get("param")
                if param not in ("model", "messages", "max_tokens", "max_completion_tokens"):
                    param = "unspecified"
                self.paused_until_restart = (code == "model_not_found" or param == "model" or
                                             (code in ("unsupported_parameter", "unsupported_value")
                                              and param in ("max_tokens", "max_completion_tokens")))
                if self.paused_until_restart:
                    action = "check model configuration, then restart"
                else:
                    self.resume_at = time.monotonic() + 120
                    action = "request rejected; next run in 120s"
                agent_kit.log(f"[mind] HTTP 400 code={code} param={param}: {action}")
                raise ModelPaused() from None
            if isinstance(error, dict) and any(error.get(k) == "insufficient_quota" for k in ("code", "type")):
                self.paused_until_restart = True
                agent_kit.log("[mind] HTTP 429 insufficient_quota: check API credits and billing limits, then restart")
            else:
                wait = max(wait, self.backoff)
                self.resume_at = time.monotonic() + wait
                self.backoff = min(300, 2 * self.backoff)
                agent_kit.log(f"[mind] HTTP 429: next model request in {wait}s")
            raise ModelPaused() from None
        self.backoff = 30
        return result


class ShopMind(agent_kit.Mind):
    def run_once(self, events):
        if not self.model.paused_until_restart and time.monotonic() >= self.model.resume_at:
            try:
                return super().run_once(events)
            except ModelPaused:
                pass
        wait = 3600 if self.model.paused_until_restart else self.model.resume_at - time.monotonic()
        self.wake_at = time.time() + min(3600, max(1, wait))
        # A pending sale requires an explicit decision. Finish waiting chats without
        # approving the sale or keeping callers blocked throughout the cooldown.
        for event in list(self.pending.values()):
            if not event.done.is_set():
                self.reply({"to": event.id, "text": "상점의 모델 응답이 일시 중단되었습니다. 잠시 후 다시 문의해 주세요."})
