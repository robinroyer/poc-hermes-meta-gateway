import pytest
from aiohttp import web

from mhg.auth import USER
from mhg.config import AgentConfig


@pytest.fixture
def agent_configs() -> tuple[AgentConfig, ...]:
    return (
        AgentConfig(id="agent-a", bot_id="bot-a", owner="alice", api_port=18641),
        AgentConfig(id="agent-b", bot_id="bot-b", owner="bob", api_port=18642),
    )


def signed_in_as(default_user: str = ""):
    """Stands in for the sign-in (tested in test_auth): the session user is the X-Test-User
    header, else `default_user`."""
    @web.middleware
    async def middleware(request: web.Request, handler):
        request[USER] = request.headers.get("X-Test-User", default_user)
        return await handler(request)

    return middleware


def as_user(user: str) -> dict[str, str]:
    return {"X-Test-User": user}
