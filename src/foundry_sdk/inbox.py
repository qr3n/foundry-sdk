"""Private bot message correlation shared by SDK and Gateway workers."""

import hashlib
import json
from typing import Any

from .errors import ConversationResyncRequired
from .models import BotMessage


def fingerprint(msg: BotMessage) -> str:
    fields = [
        msg.text,
        msg.media_type,
        [[b.stable_key for b in row] for row in msg.buttons],
    ]
    return hashlib.sha256(json.dumps(fields).encode()).hexdigest()


def incoming(msg: BotMessage, peer_id: int) -> bool:
    return bool(
        msg.message_id and not msg.out and msg.sender_id == msg.chat_id == peer_id
    )


def rows(raw: Any) -> list[dict]:
    return [r for r in (raw if isinstance(raw, list) else [raw]) if isinstance(r, dict)]


def anchor(state: dict, message: dict) -> None:
    mid = message.get("message_id")
    if not mid:
        raise ValueError("Missing Telegram message ID")
    state.update(floor=mid, anchor_id=mid,last_message=message, watched=None, revision=None)


def watch(state: dict, menu: BotMessage, latest: list[dict]) -> None:
    state.update(
        floor=max(
            [state.get("floor", 0), menu.message_id or 0]
            + [r.get("message_id") or 0 for r in latest]
        ),
        watched=menu.message_id,
        revision=fingerprint(menu),
    )


def accept(state: dict, raw: dict, peer_id: int) -> BotMessage | None:
    msg = BotMessage.from_dict(raw)
    if not incoming(msg, peer_id) or not msg.message_id:
        return None
    if msg.reply_to_msg_id and state.get("anchor_id") and msg.reply_to_msg_id not in {state["anchor_id"],state.get("watched")}:return None
    if msg.message_id <= state.get("floor", 0):
        if msg.message_id != state.get("watched") or fingerprint(msg) == state.get(
            "revision"
        ):
            return None
    state.update(
        floor=max(msg.message_id, state.get("floor", 0)),
        watched=msg.message_id,
        revision=fingerprint(msg),
    )
    return msg


async def snapshot(read: Any, state: dict) -> list[dict]:
    """Recover new replies in chronological order, including edits to the menu."""
    offset = 0
    items: list[dict] = []
    for _ in range(10):
        page = rows(await read(limit=100, offset_id=offset))
        items.extend(page)
        oldest = min((m.get("message_id") or 0 for m in page), default=0)
        if len(page) < 100 or oldest <= state.get("floor", 0):
            break
        if offset and oldest >= offset:
            raise ConversationResyncRequired("Message history did not advance")
        offset = oldest
    else:
        raise ConversationResyncRequired("Reply gap exceeds 1000 messages")
    if state.get("watched") and not any(
        m.get("message_id") == state["watched"] for m in items
    ):
        items.extend(rows(await read(ids=state["watched"])))
    return sorted(items, key=lambda m: m.get("message_id") or 0)
