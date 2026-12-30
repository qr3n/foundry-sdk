"""In-memory Telegram-free fixtures for SDK integration tests."""

import json
from datetime import datetime, timezone
import httpx


class TestTransport(httpx.MockTransport):
    """Supply raw incoming replies in chronological order. Each write releases one."""

    __test__ = False

    def __init__(self, replies: tuple[dict, ...] = ()):
        self.accounts: list[dict] = [
            {"id": 1, "status": "active", "username": "fixture"}
        ]
        self.messages: list[dict] = []
        self.replies = list(replies)
        self.events: list[dict] = []
        self.writes: list[dict] = []
        super().__init__(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content or b"{}")

        def ok(data):
            return httpx.Response(200, json=data)

        if path in {"/health", "/ready"}:
            return ok({"status": "ok" if path == "/health" else "ready"})
        if path == "/v1/accounts":
            return ok(
                [
                    a
                    for a in self.accounts
                    if a["id"] > int(request.url.params.get("after_id", 0))
                ][: int(request.url.params.get("limit", 100))]
            )
        if path == "/v1/events/history":
            params = request.url.params
            after = int(params.get("since_id", 0))
            limit = int(params.get("limit", 100))
            rows = [event for event in self.events if event["id"] > after]
            return ok(rows[:limit] if after else rows[-limit:])
        if path == "/v1/accounts/id:1":
            return ok(self.accounts[0])
        if "/listen/" in path or "/dialog/" in path:
            return ok({"listening": True, "account_id": 1})
        if path.endswith("/get_entity"):
            return ok({"id": 100, "is_bot": True})
        if path.endswith("/get_messages"):
            if body.get("ids"):
                return ok(
                    next(
                        (m for m in self.messages if m["message_id"] == body["ids"]),
                        None,
                    )
                )
            return ok(self.messages[::-1][: body.get("limit", 20)])
        if path.endswith(("/send_message", "/click_button", "/start_bot")):
            self.writes.append(body)
            msg = {
                "message_id": len(self.messages) + 1,
                "chat_id": 100,
                "out": True,
                "text": body.get("message", "/start"),
            }
            if not path.endswith("/click_button"):
                self.messages.append(msg)
            if self.replies:
                self.messages.append(
                    {
                        "message_id": len(self.messages) + 1,
                        "chat_id": 100,
                        "sender_id": 100,
                        **self.replies.pop(0),
                    }
                )
                reply = self.messages[-1]
                edited = any(
                    m["message_id"] == reply["message_id"] for m in self.messages[:-1]
                )
                if edited:
                    self.messages = [
                        m
                        for m in self.messages[:-1]
                        if m["message_id"] != reply["message_id"]
                    ] + [reply]
                self.events.append(
                    {
                        "id": len(self.events) + 1,
                        "type": "tg.message_edited" if edited else "tg.new_message",
                        "account_id": 1,
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "data": reply,
                    }
                )
            if path.endswith("/start_bot"):
                return ok({"sent": msg})
            if path.endswith("/click_button"):
                return ok({"clicked": True, "kind": "callback"})
            return ok(msg)
        return httpx.Response(404, json={"code": "fixture_missing"})
