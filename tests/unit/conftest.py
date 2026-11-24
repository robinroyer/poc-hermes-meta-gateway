import pytest

from mhg.config import AgentConfig


@pytest.fixture
def agent_configs() -> tuple[AgentConfig, ...]:
    return (
        AgentConfig(id="agent-a", bot_id="bot-a", owner="alice", api_port=18641),
        AgentConfig(id="agent-b", bot_id="bot-b", owner="bob", api_port=18642),
    )
