"""Fake NAS for the Hermes Chronos managed-cron contract.

Hermes arms one one-shot per job (provision); at fire_at we wake the agent if needed and
call its /api/cron/fire with a short-lived RS256 JWT it verifies against our JWKS."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
import jwt
from aiohttp import web
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from mhg.hermes_jobs import CronMeta, HermesJobsClient
from mhg.lifecycle import Lifecycle
from mhg.registry import AgentRuntime, Registry, State

HttpPost = Callable[[str, str, dict], Awaitable[int]]
logger = logging.getLogger(__name__)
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
    fire_at_text: str = ""
    firing: bool = False
    task: asyncio.Task | None = field(default=None, repr=False)
    meta: CronMeta | None = None
    last_fire_at: str | None = None
    last_status: str | None = None

    def __post_init__(self) -> None:
        # Hermes compares fire_at by string equality, so the wire text is kept verbatim.
        self.fire_at_text = self.fire_at_text or self.fire_at.isoformat()


@dataclass
class _Memo:
    """What the catalogue keeps about a job that is not armed right now."""

    meta: CronMeta | None = None
    last_fire_at: str | None = None
    last_status: str | None = None


def _parse_fire_at(text: str) -> datetime:
    moment = datetime.fromisoformat(text)
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def _bad_request(message: str) -> web.HTTPBadRequest:
    return web.HTTPBadRequest(text=json.dumps({"error": message}), content_type="application/json")


async def _json_object(request: web.Request) -> dict:
    try:
        body = await request.json()
    except ValueError:
        raise _bad_request("body must be valid JSON") from None
    if not isinstance(body, dict):
        raise _bad_request("body must be a JSON object")
    return body


def _required_str(body: dict, key: str) -> str:
    value = body.get(key)
    if not isinstance(value, str) or not value:
        raise _bad_request(f"{key} must be a non-empty string")
    return value


def _parse_provision(body: dict) -> tuple[str, str, datetime, str]:
    job_id = _required_str(body, "job_id")
    fire_at_text = _required_str(body, "fire_at")
    callback_url = _required_str(body, "agent_callback_url")
    try:
        fire_at = _parse_fire_at(fire_at_text)
    except ValueError:
        raise _bad_request("fire_at must be an ISO-8601 timestamp") from None
    parsed_url = urlparse(callback_url)
    if parsed_url.scheme not in {"http", "https"} or not parsed_url.netloc:
        raise _bad_request("agent_callback_url must be an http(s) URL")
    return job_id, fire_at_text, fire_at, callback_url


def _job_to_row(job: ArmedJob) -> dict:
    return {
        "agent_id": job.agent_id, "job_id": job.job_id, "fire_at_text": job.fire_at_text,
        "schedule_id": job.schedule_id, "callback_url": job.callback_url,
        "meta": asdict(job.meta) if job.meta else None,
        "last_fire_at": job.last_fire_at, "last_status": job.last_status,
    }


def cron_view(job: ArmedJob) -> dict:
    """What the UIs show of a job; metadata fields are None until Hermes' answer is known."""
    meta = job.meta
    return {
        "job_id": job.job_id,
        "name": meta.name if meta else None,
        "schedule": meta.schedule if meta else None,
        "prompt": meta.prompt if meta else None,
        "deliver": meta.deliver if meta else None,
        "fire_at": job.fire_at_text,
        "last_fire_at": job.last_fire_at,
        "last_status": job.last_status,
    }


def _job_from_row(row: dict) -> ArmedJob:
    return ArmedJob(
        row["agent_id"], row["job_id"], _parse_fire_at(row["fire_at_text"]), row["schedule_id"],
        row["callback_url"], row["fire_at_text"],
        meta=CronMeta(**row["meta"]) if row["meta"] else None,
        last_fire_at=row["last_fire_at"], last_status=row["last_status"],
    )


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
        jobs: HermesJobsClient | None = None,
        store_path: Path | None = None,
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
        self._jobs = jobs
        self._store_path = store_path
        self._armed: dict[tuple[str, str], ArmedJob] = {}
        self._memos: dict[tuple[str, str], _Memo] = {}
        self._enrichments: set[asyncio.Task] = set()

    def armed_for(self, agent_id: str) -> list[ArmedJob]:
        jobs = [job for (owner, _), job in self._armed.items() if owner == agent_id]
        return sorted(jobs, key=lambda job: job.fire_at)

    def all_jobs(self) -> list[ArmedJob]:
        return sorted(self._armed.values(), key=lambda job: (job.agent_id, job.fire_at))

    def remember_meta(self, agent_id: str, meta: CronMeta) -> None:
        key = (agent_id, meta.job_id)
        target = self._armed.get(key) or self._memos.setdefault(key, _Memo())
        target.meta = meta
        self._persist()

    def forget(self, agent_id: str, job_id: str) -> None:
        self._drop(agent_id, job_id)
        self._registry.log(agent_id, "cron.forget", job_id)

    def restore(self) -> None:
        if self._store_path is None or not self._store_path.exists():
            return
        for row in json.loads(self._store_path.read_text()):
            if self._registry.find(row["agent_id"]) is None:
                logger.warning("chronos: skipping persisted job %s of unknown agent %s",
                               row["job_id"], row["agent_id"])
                continue
            if (row["agent_id"], row["job_id"]) in self._armed:
                continue
            job = _job_from_row(row)
            self._arm(job)
            self._registry.log(job.agent_id, "cron.restore", f"{job.job_id} @ {job.fire_at_text}")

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
        job_id, fire_at_text, fire_at, callback_url = _parse_provision(await _json_object(request))
        key = (agent.id, job_id)
        existing = self._armed.get(key)
        if existing and existing.fire_at_text == fire_at_text:
            return web.json_response({"schedule_id": existing.schedule_id})
        job = ArmedJob(agent.id, job_id, fire_at, uuid.uuid4().hex, callback_url, fire_at_text)
        previous = existing or self._memos.pop(key, None)
        if previous:
            job.meta, job.last_fire_at, job.last_status = (
                previous.meta, previous.last_fire_at, previous.last_status)
        self._disarm(agent.id, job_id)
        self._arm(job)
        self._persist()
        self._registry.log(agent.id, "cron.provision", f"{job.job_id} @ {job.fire_at.isoformat()}")
        if job.meta is None:
            self._start_enrichment(job)
        return web.json_response({"schedule_id": job.schedule_id})

    async def _cancel(self, request: web.Request) -> web.Response:
        agent = self._caller(request)
        job_id = _required_str(await _json_object(request), "job_id")
        job = self._drop(agent.id, job_id)
        if job:
            note = " (already firing, fire continues)" if job.firing else ""
            self._registry.log(agent.id, "cron.cancel", job_id + note)
        return web.json_response({"ok": True})

    async def _list(self, request: web.Request) -> web.Response:
        agent = self._caller(request)
        armed = [{"job_id": j.job_id, "fire_at": j.fire_at_text, "schedule_id": j.schedule_id}
                 for j in self.armed_for(agent.id)]
        return web.json_response({"armed": armed})

    async def _jwks(self, _: web.Request) -> web.Response:
        return web.json_response(self._signer.jwks())

    def _arm(self, job: ArmedJob) -> None:
        self._armed[(job.agent_id, job.job_id)] = job
        job.task = asyncio.create_task(self._fire_when_due(job))

    def _disarm(self, agent_id: str, job_id: str) -> ArmedJob | None:
        job = self._armed.pop((agent_id, job_id), None)
        if job and job.task and not job.firing:
            job.task.cancel()
        return job

    def _drop(self, agent_id: str, job_id: str) -> ArmedJob | None:
        job = self._disarm(agent_id, job_id)
        self._memos.pop((agent_id, job_id), None)
        self._persist()
        return job

    def _persist(self) -> None:
        if self._store_path is None:
            return
        rows = [_job_to_row(job) for job in self.all_jobs()]
        scratch = self._store_path.with_suffix(".tmp")
        scratch.write_text(json.dumps(rows, indent=2))
        scratch.chmod(0o600)
        os.replace(scratch, self._store_path)

    def _start_enrichment(self, job: ArmedJob) -> None:
        if self._jobs is None:
            return
        task = asyncio.create_task(self._enrich(job.agent_id, job.job_id))
        self._enrichments.add(task)
        task.add_done_callback(self._enrichments.discard)

    async def _enrich(self, agent_id: str, job_id: str) -> None:
        try:
            meta = await self._jobs.get(self._registry.get(agent_id), job_id)
        except Exception as exc:
            logger.exception("chronos: metadata fetch of %s for %s failed", job_id, agent_id)
            self._registry.log(agent_id, "error", f"cron {job_id}: metadata fetch failed: {exc!r}")
            return
        if meta is None:
            self._registry.log(agent_id, "error", f"cron {job_id}: unknown to Hermes, no metadata")
            return
        job = self._armed.get((agent_id, job_id))
        if job and job.meta is None:
            job.meta = meta
            self._persist()
            self._registry.log(agent_id, "cron.meta", f"{job_id}: {meta.name}")

    def _record_fire(self, job: ArmedJob, status: str) -> None:
        job.last_fire_at, job.last_status = job.fire_at_text, status
        current = self._armed.get((job.agent_id, job.job_id))
        if current is not None and current is not job:
            current.last_fire_at, current.last_status = job.last_fire_at, status
        self._persist()

    async def _fire_when_due(self, job: ArmedJob) -> None:
        delay = (job.fire_at - datetime.now(UTC)).total_seconds()
        if delay > 0:
            await asyncio.sleep(delay)
        job.firing = True
        try:
            await self.fire(job)
        except Exception as exc:
            logger.exception("chronos: fire of %s for %s failed", job.job_id, job.agent_id)
            self._registry.log(job.agent_id, "error", f"cron {job.job_id}: fire failed: {exc!r}")
            self._record_fire(job, "failed")
        self._retire(job)

    def _retire(self, job: ArmedJob) -> None:
        """Hermes re-arms after a completed fire; a cancelled fire never gets here, so restore() redoes it."""
        key = (job.agent_id, job.job_id)
        if self._armed.get(key) is job:
            del self._armed[key]
            self._memos[key] = _Memo(job.meta, job.last_fire_at, job.last_status)
            self._persist()

    async def fire(self, job: ArmedJob) -> None:
        agent = self._registry.get(job.agent_id)
        self._registry.log(agent.id, "cron.fire", f"{job.job_id} due")
        self._lifecycle.ensure_awake(agent, f"cron {job.job_id}")
        if not await self._registry.wait_for_state(agent, State.RUNNING, self._wake_timeout_s):
            self._registry.log(agent.id, "error", f"cron {job.job_id}: agent not running, trying anyway")
        self._record_fire(job, await self._post_fire(agent, job))

    async def _post_fire(self, agent: AgentRuntime, job: ArmedJob) -> str:
        url = job.callback_url.rstrip("/") + "/api/cron/fire"
        body = {"job_id": job.job_id, "fire_at": job.fire_at_text}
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
                return f"accepted {status}"
            if status in _FATAL:
                self._registry.log(agent.id, "error", f"cron {job.job_id} refused: {status}")
                return f"refused {status}"
            self._registry.log(agent.id, "cron.retry", f"{job.job_id} attempt {attempt}: {detail}")
            await asyncio.sleep(self._retry_delay_s)
        self._registry.log(agent.id, "error", f"cron {job.job_id}: gave up")
        return "gave up"
