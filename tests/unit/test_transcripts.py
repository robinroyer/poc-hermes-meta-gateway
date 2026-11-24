from mhg.config import AgentConfig
from mhg.registry import AgentRuntime
from mhg.transcripts import Transcripts

AGENT = AgentRuntime(AgentConfig("agent-a", "bot-a", "alice", 18641))


def test_send_appends_agent_message_to_the_agents_bot_chat():
    transcripts = Transcripts(clock=lambda: 1.0)
    result = transcripts.handle_outbound(AGENT, {"op": "send", "chat_id": "alice", "content": "hi"})
    assert result["success"] is True
    [message] = transcripts.get("bot-a", "alice")
    assert (message.sender, message.text, message.id) == ("agent", "hi", result["message_id"])


def test_edit_replaces_text_and_other_ops_succeed():
    transcripts = Transcripts()
    sent = transcripts.handle_outbound(AGENT, {"op": "send", "chat_id": "alice", "content": "v1"})
    edit = {"op": "edit", "chat_id": "alice", "message_id": sent["message_id"], "content": "v2"}
    assert transcripts.handle_outbound(AGENT, edit) == {"success": True}
    assert transcripts.get("bot-a", "alice")[0].text == "v2"
    assert transcripts.handle_outbound(AGENT, {"op": "typing", "chat_id": "alice"}) == {"success": True}
    info = transcripts.handle_outbound(AGENT, {"op": "get_chat_info", "chat_id": "alice"})
    assert info["name"] == "alice" and info["type"] == "dm"
