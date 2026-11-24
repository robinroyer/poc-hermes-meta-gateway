"""Fake NAS for the Hermes Chronos managed-cron contract.

Hermes arms one one-shot per job (provision); at fire_at we wake the agent if needed and
call its /api/cron/fire with a short-lived RS256 JWT it verifies against our JWKS."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import aiohttp
import jwt
from aiohttp import web
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from mhg.lifecycle import Lifecycle
from mhg.registry import AgentRuntime, Registry, State

HttpPost = Callable[[str, str, dict], Awaitable[int]]
_DONE = {200, 202}
_FATAL = {400, 401, 403, 404}


class JwtSigner:
    KID = "mhg-1"

    def __init__(self, private_key: rsa.RSAPrivateKey) -> None:
        self._key = private_key

    @classmethod
    def load_or_create(cls, path: Path) -> JwtSigner:
        if path.exists():
            return cls(serialization.load_pem_private_key(path.read_bytes(), password=None))
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        path.write_bytes(key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ))
        path.chmod(0o600)
        return cls(key)

    def jwks(self) -> dict:
        jwk = json.loads(RSAAlgorithm.to_jwk(self._key.public_key()))
        jwk.update(kid=self.KID, alg="RS256", use="sig")
        return {"keys": [jwk]}

    def mint(self, *, issuer: str, audience: str, ttl_s: int = 120, now: int | None = None) -> str:
        issued = int(now if now is not None else time.time())
        claims = {"iss": issuer, "aud": audience, "purpose": "cron_fire",
                  "iat": issued, "nbf": issued, "exp": issued + ttl_s}
        return jwt.encode(claims, self._key, algorithm="RS256", headers={"kid": self.KID})


@dataclass
class ArmedJob:
    agent_id: str
    job_id: str
    fire_at: datetime
    schedule_id: str
    callback_url: str
    firing: bool = False
    task: asyncio.Task | None = field(default=None, repr=False)


def _parse_fire_at(text: str) -> datetime:
    moment = datetime.fromisoformat(text)
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


class ChronosNas:
    def __init__(
        self,
        registry: Registry,
        lifecycle: Lifecycle,
        signer: JwtSigner,
        *,
        portal_url: str,
        agent_for_token: Callable[[str], AgentRuntime | None],
        http_post: HttpPost,
        retry_delay_s: float = 5.0,
        max_attempts: int = 24,
        wake_timeout_s: float = 120.0,
    ) -> None:
        self._registry = registry
        self._lifecycle = lifecycle
        self._signer = signer
        self._portal_url = portal_url
        self._agent_for_token = agent_for_token
        self._http_post = http_post
        self._retry_delay_s = retry_delay_s
        self._max_attempts = max_attempts
        self._wake_timeout_s = wake_timeout_s
        self._armed: dict[tuple[str, str], ArmedJob] = {}

    def armed_for(self, agent_id: str) -> list[ArmedJob]:
        jobs = [job for (owner, _), job in self._armed.items() if owner == agent_id]
        return sorted(jobs, key=lambda job: job.fire_at)

    def add_routes(self, app: web.Application) -> None:
        app.router.add_post("/api/agent-cron/provision", self._provision)
        app.router.add_post("/api/agent-cron/cancel", self._cancel)
        app.router.add_get("/api/agent-cron/list", self._list)
        app.router.add_get("/.well-known/jwks.json", self._jwks)

    def _caller(self, request: web.Request) -> AgentRuntime:
        token = request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
        agent = self._agent_for_token(token)
        if agent is None:
            raise web.HTTPUnauthorized(text='{"error":"unauthorized"}', content_type="application/json")
        return agent

    async def _provision(self, request: web.Request) -> web.Response:
        agent = self._caller(request)
        body = await request.json()
        job = ArmedJob(agent.id, body["job_id"], _parse_fire_at(body["fire_at"]),
                       uuid.uuid4().hex, body["agent_callback_url"])
        self._disarm(agent.id, job.job_id)
        self._armed[(agent.id, job.job_id)] = job
        job.task = asyncio.create_task(self._fire_when_due(job))
        self._registry.log(agent.id, "cron.provision", f"{job.job_id} @ {job.fire_at.isoformat()}")
        return web.json_response({"schedule_id": job.schedule_id})

    async def _cancel(self, request: web.Request) -> web.Response:
        agent = self._caller(request)
        job_id = (await request.json())["job_id"]
        if self._disarm(agent.id, job_id):
            self._registry.log(agent.id, "cron.cancel", job_id)
        return web.json_response({"ok": True})

    async def _list(self, request: web.Request) -> web.Response:
        agent = self._caller(request)
        armed = [{"job_id": j.job_id, "fire_at": j.fire_at.isoformat(), "schedule_id": j.schedule_id}
                 for j in self.armed_for(agent.id)]
        return web.json_response({"armed": armed})

    async def _jwks(self, _: web.Request) -> web.Response:
        return web.json_response(self._signer.jwks())

    def _disarm(self, agent_id: str, job_id: str) -> bool:
        job = self._armed.pop((agent_id, job_id), None)
        if job and job.task and not job.firing:
            job.task.cancel()
        return job is not None

    async def _fire_when_due(self, job: ArmedJob) -> None:
        delay = (job.fire_at - datetime.now(UTC)).total_seconds()
        if delay > 0:
            await asyncio.sleep(delay)
        job.firing = True
        try:
            await self.fire(job)
        finally:
            key = (job.agent_id, job.job_id)
            if self._armed.get(key) is job:
                del self._armed[key]

    async def fire(self, job: ArmedJob) -> None:
        agent = self._registry.get(job.agent_id)
        self._registry.log(agent.id, "cron.fire", f"{job.job_id} due")
        self._lifecycle.ensure_awake(agent, f"cron {job.job_id}")
        if not await self._registry.wait_for_state(agent, State.RUNNING, self._wake_timeout_s):
            self._registry.log(agent.id, "error", f"cron {job.job_id}: agent not running, trying anyway")
        await self._post_fire(agent, job)

    async def _post_fire(self, agent: AgentRuntime, job: ArmedJob) -> None:
        url = job.callback_url.rstrip("/") + "/api/cron/fire"
        body = {"job_id": job.job_id, "fire_at": job.fire_at.isoformat()}
        for attempt in range(1, self._max_attempts + 1):
            token = self._signer.mint(issuer=self._portal_url, audience=f"agent:{agent.id}")
            try:
                status = await self._http_post(url, token, body)
            except (OSError, aiohttp.ClientError, TimeoutError) as exc:
                status, detail = None, str(exc) or type(exc).__name__
            else:
                detail = str(status)
            if status in _DONE:
                self._registry.log(agent.id, "cron.fired", f"{job.job_id} → {status}")
                return
            if status in _FATAL:
                self._registry.log(agent.id, "error", f"cron {job.job_id} refused: {status}")
                return
            self._registry.log(agent.id, "cron.retry", f"{job.job_id} attempt {attempt}: {detail}")
            await asyncio.sleep(self._retry_delay_s)
        self._registry.log(agent.id, "error", f"cron {job.job_id}: gave up")
