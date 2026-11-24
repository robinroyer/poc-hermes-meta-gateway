"""Client for the jobs API each Hermes agent serves (/api/jobs, bearer API_SERVER_KEY)."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from urllib.parse import quote

import aiohttp

from mhg.registry import AgentRuntime

BAD_RESPONSE = 502  # status reported when a 2xx answer is not the expected job payload
MAX_ERROR_TEXT = 200


class HermesJobsError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class CronMeta:
    job_id: str
    name: str
    schedule: str
    prompt: str
    deliver: str


def _meta_from(payload: object) -> CronMeta:
    job = payload.get("job") if isinstance(payload, dict) else None
    if not isinstance(job, dict) or "id" not in job:
        raise HermesJobsError(BAD_RESPONSE, "unexpected response from Hermes")
    schedule = job.get("schedule_display") or str(job.get("schedule", ""))
    return CronMeta(job["id"], job.get("name", ""), schedule, job.get("prompt", ""),
                    job.get("deliver", ""))


def _parse_json(text: str) -> object:
    try:
        return json.loads(text)
    except ValueError:
        return None


def _error_text(payload: object, text: str, status: int) -> str:
    error = payload.get("error") if isinstance(payload, dict) else None
    if isinstance(error, dict):
        error = error.get("message")
    if not error and payload is None:
        error = text.strip()[:MAX_ERROR_TEXT]
    return str(error) if error else f"HTTP {status}"


def _job_path(job_id: str) -> str:
    return f"/api/jobs/{quote(job_id, safe='')}"


class HermesJobsClient:
    def __init__(
        self,
        session_getter: Callable[[], aiohttp.ClientSession],
        api_key_for: Callable[[str], str],
        timeout_s: float = 15.0,
    ) -> None:
        self._session_getter = session_getter
        self._api_key_for = api_key_for
        self._timeout = aiohttp.ClientTimeout(total=timeout_s)

    async def create(
        self, agent: AgentRuntime, *, name: str, schedule: str, prompt: str, deliver: str
    ) -> CronMeta:
        body = {"name": name, "schedule": schedule, "prompt": prompt, "deliver": deliver}
        payload = await self._call("POST", agent, "/api/jobs", json=body)
        return _meta_from(payload)

    async def get(self, agent: AgentRuntime, job_id: str) -> CronMeta | None:
        payload = await self._call("GET", agent, _job_path(job_id), missing_ok=True)
        return _meta_from(payload) if payload is not None else None

    async def delete(self, agent: AgentRuntime, job_id: str) -> bool:
        payload = await self._call("DELETE", agent, _job_path(job_id), missing_ok=True)
        return payload is not None

    async def _call(
        self, method: str, agent: AgentRuntime, path: str, *,
        json: dict | None = None, missing_ok: bool = False,
    ) -> object | None:
        """The parsed body ({} when it is not JSON), or None for a tolerated 404."""
        url = f"http://127.0.0.1:{agent.config.api_port}{path}"
        headers = {"Authorization": f"Bearer {self._api_key_for(agent.id)}"}
        async with self._session_getter().request(
            method, url, json=json, headers=headers, timeout=self._timeout
        ) as response:
            text = await response.text()
            payload = _parse_json(text)
            if response.status == 404 and missing_ok:
                return None
            if response.status >= 300:
                raise HermesJobsError(response.status, _error_text(payload, text, response.status))
            return payload if payload is not None else {}
