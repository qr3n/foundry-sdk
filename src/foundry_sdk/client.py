"""Async Remote SDK client connecting projects to the Foundry Gateway without touching raw keys."""

import asyncio
import contextlib
import json
import math
import os
import re
from urllib.parse import quote
from . import resources, errors
from .handles import BotClient
import uuid
from copy import copy
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional, Sequence, Tuple, Union
from urllib.parse import unquote, urlencode

import httpx
import websockets

from ._optional import has_legithon, require_legithon
from .bot import (
    BotConversation,
    BotFlow,
    BotMenuGraph,
    BotMenuNode,
    BotMenuEdge,
    ExplorationPolicy,
)
from . import inbox
from .flow_spec import validate_flow, validate_selector
from .enums import AccountStatus, ProxyProtocol, ProxyStatus, SpamStatus
from .errors import GatewayError, RemoteRPCError
from .files import checked_bytes
from .models import (
    BatchJoinConfig,
    BotMenuSnapshot,
    BotMessage,
    ChannelPostSpec,
    FoundryEvent,
    JoinConfig,
    PaidMediaItem,
    ProfileSpec,
)
from .wire import PostPayload, Uploads


def _profile_spec_to_payload(spec: ProfileSpec, parts: Uploads) -> Dict[str, Any]:
    tracks = spec.music if isinstance(spec.music, list) else [spec.music]
    if any(item is not None and item.document is not None for item in tracks):
        raise ValueError("Remote profiles require a music file or a message reference")
    data = asdict(spec)
    for name in ("avatar", "avatar_video", "fallback_avatar"):
        data[name] = parts.add(data[name], name + ".bin")
    channel = data["create_personal_channel"]
    if channel:
        channel["avatar"] = parts.add(channel["avatar"], "channel.jpg")
    if data["music"] is not None:
        tracks_data = (
            data["music"] if isinstance(data["music"], list) else [data["music"]]
        )
        for track in tracks_data:
            track.pop("document")
            if not track["file_name"] and isinstance(track["file"], (str, Path)):
                track["file_name"] = Path(track["file"]).name
            track["file"] = parts.add(track["file"], track["file_name"] or "music.mp3")
    return data


def _account_id(value: int | str) -> str:
    if type(value) is int and value > 0:
        return f"id:{value}"
    if (
        not isinstance(value, str)
        or not value.strip()
        or value in {".", ".."}
        or any(c in value for c in "/?#%")
    ):
        raise ValueError("Invalid account identifier")
    return value


def _batch_id(value: int | str) -> str:
    if type(value) is int:
        return f"id:{value}"
    return "name:" + quote(str(value), safe="")


class RemoteAccountClient:
    """Telethon-compatible remote client executing every action on the Foundry Gateway."""

    def __init__(
        self,
        foundry_client: "FoundryClient",
        identifier: Union[int, str],
        *,
        account_info: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._client = foundry_client
        self.identifier = _account_id(identifier)
        self.sessions = resources.Sessions(self)
        self.channels = resources.Channels(self)
        self._ident = self.identifier
        self.account_info: Optional[Dict[str, Any]] = account_info

    async def __aenter__(self) -> "RemoteAccountClient":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    async def get_me(self) -> Dict[str, Any]:
        """Read the Telegram identity of the selected account."""
        return await self._client._request_json(
            "POST", f"/v1/accounts/{self._ident}/ops/get_me"
        )

    async def get_entity(self, peer: Any) -> Dict[str, Any]:
        """Resolve a peer to a JSON record on the Gateway."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/get_entity",
            json={"peer": peer},
        )

    def bot(self, bot: str | int) -> BotClient:
        """Bind a Telegram bot to this user account."""
        return BotClient(self, bot)

    def conversation(
        self,
        bot: Any,
        *,
        payload: Optional[str] = None,
        timeout: float = 30.0,
        auto_start: bool = False,
    ) -> BotConversation:
        """Open a correlated high-level conversation with a Telegram bot."""
        return BotConversation(
            self,
            bot,
            payload=payload,
            timeout=timeout,
            auto_start=auto_start,
        )

    async def inspect_bot(self, bot: Any, *, limit: int = 20) -> BotMenuSnapshot:
        """Inspect recent bot messages and buttons without triggering a button."""
        entity = await self.get_entity(bot)
        if not entity.get("is_bot") or not entity.get("id"):
            raise ValueError("Expected a Telegram bot")
        raw = await self.get_messages(bot, limit=limit)
        rows = raw if isinstance(raw, list) else [raw]
        messages = tuple(
            BotMessage.from_dict(item) for item in rows if isinstance(item, dict)
        )
        return BotMenuSnapshot(bot=entity, messages=messages)

    async def explore_bot(
        self,
        bot: Any,
        *,
        payload: Optional[str] = None,
        timeout: float = 30.0,
        policy: Optional[ExplorationPolicy] = None,
    ) -> BotMenuGraph:
        """Explore an unknown bot menu under explicit safety limits."""
        policy = policy or ExplorationPolicy()
        policy.validate()
        if not (policy.allow_callback or policy.allow_reply):
            snap = await self.inspect_bot(bot)
            msg = next(
                (m for m in snap.messages if inbox.incoming(m, snap.bot["id"])), None
            )
            if not msg:
                return BotMenuGraph()
            key = inbox.fingerprint(msg)
            edges = [
                BotMenuEdge(key, None, b, True, "url")
                for b in msg.all_buttons()
                if policy.allows(b)
            ]
            return BotMenuGraph(nodes=[BotMenuNode(key, msg, 0)], edges=edges)
        handle = await self.bot(bot).explore(
            payload=payload, timeout=timeout, **asdict(policy)
        )
        return await handle.wait(timeout=timeout * policy.max_actions + 10)

    async def run_flow(
        self, bot: str | int, flow: BotFlow, *, timeout: float = 30
    ) -> dict:
        """Execute a short local flow. Include Start explicitly when needed."""
        flow.to_dict()
        async with self.conversation(
            bot, auto_start=False, timeout=timeout
        ) as conversation:
            return await conversation.run(flow)

    async def start_flow(
        self,
        bot: str | int,
        flow: BotFlow | dict,
        *,
        project: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Submit a durable flow. Reuse run_id only for the identical request."""
        spec = flow.to_dict() if isinstance(flow, BotFlow) else validate_flow(flow)
        rid = uuid.uuid4().hex if run_id is None else run_id
        body = {
            "account": self._ident,
            "bot": bot,
            "flow": spec,
            "project": self._client._project if project is None else project,
            "run_id": rid,
        }
        try:
            return await self._client._request_json("POST", "/v1/bot-flows", json=body)
        except httpx.TransportError as exc:
            raise errors.OutcomeUnknown(
                f"Unknown submission outcome. Query bot flow {rid}", operation_id=rid
            ) from exc

    async def schedule_flow(
        self, bot: str | int, flow: BotFlow | dict, run_at: datetime, *, run_id: str
    ) -> dict:
        """Schedule submission. The job tracks dispatch, run_id tracks execution."""
        if run_at.utcoffset() is None:
            raise ValueError("Expected an aware run_at")
        account = await self._client.get_account(self.identifier)
        spec = flow.to_dict() if isinstance(flow, BotFlow) else validate_flow(flow)
        return await self._client.schedule_job(
            "bot_flow",
            run_at,
            account_id=account["id"],
            payload={"bot": bot, "flow": spec, "run_id": run_id},
            max_attempts=1,
            dedupe_pending=True,
        )

    async def get_input_entity(self, peer: Any) -> Any:
        """Resolve a native input object. Requires Legithon on the client."""
        require_legithon()
        from telethon.extensions import BinaryReader
        from telethon.tl.tlobject import TLObject

        if isinstance(peer, TLObject):
            return peer
        resp = await self._client._request_raw(
            "POST",
            f"/v1/accounts/{self._ident}/tl/input-entity",
            json={"peer": peer},
        )
        with BinaryReader(resp.content) as reader:
            return reader.tgread_object()

    async def _get_input_dialog(self, peer: Any) -> Any:
        require_legithon()
        from telethon import types, utils

        if isinstance(peer, types.InputDialogPeerFolder):
            return peer
        if isinstance(peer, types.InputDialogPeer):
            peer = peer.peer
        return types.InputDialogPeer(
            peer=utils.get_input_peer(await self.get_input_entity(peer))
        )

    async def _get_input_notify(self, peer: Any) -> Any:
        require_legithon()
        from telethon import types, utils

        if isinstance(peer, (types.InputNotifyPeer, types.InputNotifyForumTopic)):
            ready = copy(peer)
            ready.peer = utils.get_input_peer(await self.get_input_entity(peer.peer))
            return ready
        if (
            getattr(peer, "SUBCLASS_OF_ID", None)
            == types.InputNotifyPeer.SUBCLASS_OF_ID
        ):
            return peer
        return types.InputNotifyPeer(
            peer=utils.get_input_peer(await self.get_input_entity(peer))
        )

    async def get_dialogs(self, *, limit: int = 50) -> List[Dict[str, Any]]:
        """Read recent dialogs, up to limit entries."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/get_dialogs",
            json={"limit": limit},
        )

    async def get_messages(
        self,
        peer: Any,
        *,
        limit: int = 20,
        ids: Optional[Union[int, List[int]]] = None,
        search: Optional[str] = None,
        offset_id: int = 0,
    ) -> Any:
        """Read messages by peer, IDs or search. A single ID can produce a single object."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/get_messages",
            json={
                "peer": peer,
                "limit": limit,
                "ids": ids,
                "search": search,
                "offset_id": offset_id,
            },
        )

    async def send_message(
        self,
        peer: Any,
        message: str,
        *,
        parse_mode: Optional[str] = None,
        entities: Optional[Sequence[Dict[str, Any]]] = None,
        reply_to: Optional[int] = None,
        silent: bool = False,
        link_preview: bool = True,
        buttons: Optional[Sequence[Sequence[Dict[str, Any]]]] = None,
        operation_id: str | None = None,
    ) -> resources.Message:
        """Send text immediately. A timeout does not establish whether delivery occurred."""
        return resources.Message.model_validate(
            await self._client._request_json(
                "POST",
                f"/v1/accounts/{self._ident}/ops/send_message",
                operation_id=operation_id
                if operation_id is not None
                else uuid.uuid4().hex,
                json={
                    "peer": peer,
                    "message": message,
                    "parse_mode": parse_mode,
                    "entities": list(entities) if entities is not None else None,
                    "reply_to": reply_to,
                    "silent": silent,
                    "link_preview": link_preview,
                    "buttons": [list(r) for r in buttons] if buttons else None,
                },
            )
        )

    async def edit_message(
        self,
        peer: Any,
        message_id: int,
        text: str,
        *,
        parse_mode: Optional[str] = None,
        entities: Optional[Sequence[Dict[str, Any]]] = None,
        link_preview: bool = True,
        operation_id: str | None = None,
    ) -> resources.Message:
        """Replace message text using the peer and Telegram message ID."""
        return resources.Message.model_validate(
            await self._client._request_json(
                "POST",
                f"/v1/accounts/{self._ident}/ops/edit_message",
                operation_id=operation_id
                if operation_id is not None
                else uuid.uuid4().hex,
                json={
                    "peer": peer,
                    "message_id": message_id,
                    "text": text,
                    "parse_mode": parse_mode,
                    "entities": list(entities) if entities is not None else None,
                    "link_preview": link_preview,
                },
            )
        )

    async def delete_messages(
        self,
        peer: Any,
        message_ids: Sequence[int],
        *,
        revoke: bool = True,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Delete messages. Check the revoke flag and target IDs before calling."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/delete_messages",
            operation_id=operation_id if operation_id is not None else uuid.uuid4().hex,
            json={"peer": peer, "message_ids": list(message_ids), "revoke": revoke},
        )

    async def forward_messages(
        self,
        to_peer: Any,
        message_ids: Sequence[int],
        from_peer: Any,
        *,
        operation_id: str | None = None,
    ) -> List[Dict[str, Any]]:
        """Forward the selected messages between peers."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/forward_messages",
            operation_id=operation_id if operation_id is not None else uuid.uuid4().hex,
            json={
                "to_peer": to_peer,
                "message_ids": list(message_ids),
                "from_peer": from_peer,
            },
        )

    async def click_button(
        self,
        peer: Any,
        message_id: int,
        *,
        text: Optional[str] = None,
        row: Optional[int] = None,
        col: Optional[int] = None,
        data: Optional[str] = None,
        data_b64: Optional[str] = None,
        index: Optional[int] = None,
        label: Optional[str] = None,
        label_regex: Optional[str] = None,
        password: Optional[str] = None,
        expected_menu: str | None = None,
        expected_key: str | None = None,
        expected_bot_id: int | None = None,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Trigger one button. Guard label-based selection against changed markup."""
        if label is not None and text is not None:
            raise ValueError("Choose one selector")
        validate_selector(
            dict(
                row=row,
                col=col,
                index=index,
                data=data,
                data_b64=data_b64,
                label=text if text is not None else label,
                label_regex=label_regex,
            )
        )
        if label is not None or label_regex is not None:
            raw = await self.get_messages(peer, ids=message_id)
            items = inbox.rows(raw)
            if len(items) != 1 or items[0].get("message_id") != message_id:
                from .errors import BotMessageNotFound

                raise BotMessageNotFound("Message unavailable")
            menu = BotMessage.from_dict(items[0])
            expected_menu = expected_menu or inbox.fingerprint(menu)
            button = menu.find_button(label=label, label_regex=label_regex)
            row, col = button.row, button.col
            expected_key = button.stable_key
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/click_button",
            operation_id=operation_id if operation_id is not None else uuid.uuid4().hex,
            json={
                "peer": peer,
                "message_id": message_id,
                "text": text,
                "row": row,
                "col": col,
                "data": data,
                "data_b64": data_b64,
                "index": index,
                "password": password,
                **({"expected_menu": expected_menu} if expected_menu else {}),
                **({"expected_key": expected_key} if expected_key else {}),
                **({"expected_bot_id": expected_bot_id} if expected_bot_id else {}),
            },
        )

    async def start_bot(
        self,
        bot: Any,
        payload: Optional[str] = None,
        *,
        wait_reply: bool = False,
        timeout: float = 10.0,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Start a Telegram bot for this account."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/start_bot",
            operation_id=operation_id if operation_id is not None else uuid.uuid4().hex,
            json={
                "bot": bot,
                "payload": payload,
                "wait_reply": wait_reply,
                "timeout": timeout,
            },
        )

    async def join_channel(
        self, channel: Any, *, operation_id: str | None = None
    ) -> Dict[str, Any]:
        """Join a channel using the selected account."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/join_channel",
            operation_id=operation_id if operation_id is not None else uuid.uuid4().hex,
            json={"channel": channel},
        )

    async def get_sessions(self) -> List[Dict[str, Any]]:
        """Read the account's Telegram authorizations. Treat these records as private."""
        return await self._client._request_json(
            "GET", f"/v1/accounts/{self._ident}/sessions"
        )

    async def kick_other_sessions(
        self,
        *,
        whitelist_hashes: Sequence[int] = (),
        whitelist_ips: Sequence[str] = (),
        only_unconfirmed: bool = False,
        schedule_if_fresh: bool = True,
        authorization_ttl_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Terminate other authorizations subject to the supplied filters. May schedule work."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/sessions/kick",
            json={
                "whitelist_hashes": list(whitelist_hashes),
                "whitelist_ips": list(whitelist_ips),
                "only_unconfirmed": only_unconfirmed,
                "schedule_if_fresh": schedule_if_fresh,
                "authorization_ttl_days": authorization_ttl_days,
            },
        )

    async def set_session_guard(
        self,
        *,
        auto_kick_other_sessions: Optional[bool] = None,
        auto_kick_new_sessions: Optional[bool] = None,
        authorization_ttl_days: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Change automatic authorization termination settings."""
        return await self._client._request_json(
            "PATCH",
            f"/v1/accounts/{self._ident}/sessions/guard",
            json={
                "auto_kick_other_sessions": auto_kick_other_sessions,
                "auto_kick_new_sessions": auto_kick_new_sessions,
                "authorization_ttl_days": authorization_ttl_days,
            },
        )

    async def join_chats(
        self,
        targets: Sequence[str],
        *,
        config: Optional[Union[JoinConfig, Dict[str, Any]]] = None,
        background: bool = False,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Start a join campaign for this account. Keep operation_id for status checks."""
        cfg_dict = (
            asdict(config)
            if isinstance(config, JoinConfig)
            else (dict(config) if config else {})
        )
        return await self._client._submit_campaign(
            f"/v1/accounts/{self._ident}/ops/join_chats",
            {"targets": list(targets), "config": cfg_dict},
            background,
            operation_id,
            single=True,
        )

    async def leave_channel(
        self, channel: Any, *, operation_id: str | None = None
    ) -> Dict[str, Any]:
        """Leave the specified channel."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/leave_channel",
            operation_id=operation_id if operation_id is not None else uuid.uuid4().hex,
            json={"channel": channel},
        )

    async def get_participants(
        self,
        chat: Any,
        *,
        limit: int = 100,
        search: str = "",
    ) -> List[Dict[str, Any]]:
        """Read participants visible to this account."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/get_participants",
            json={"chat": chat, "limit": limit, "search": search},
        )

    async def send_reaction(
        self,
        peer: Any,
        message_id: int,
        emoticon: str = "👍",
        *,
        big: bool = False,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """React to a Telegram message."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/send_reaction",
            operation_id=operation_id if operation_id is not None else uuid.uuid4().hex,
            json={
                "peer": peer,
                "message_id": message_id,
                "emoticon": emoticon,
                "big": big,
            },
        )

    async def mark_read(
        self,
        peer: Any,
        *,
        max_id: Optional[int] = None,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Advance the read marker for this peer."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/mark_read",
            operation_id=operation_id if operation_id is not None else uuid.uuid4().hex,
            json={"peer": peer, "max_id": max_id},
        )

    async def upload_file(
        self,
        file: Union[str, Path, bytes, bytearray],
        *,
        file_name: Optional[str] = None,
    ) -> Any:
        """Upload to Telegram and decode the native file handle. Requires Legithon."""
        require_legithon()
        from telethon.extensions import BinaryReader

        if isinstance(file, (str, Path)):
            p = Path(file)
            raw = await asyncio.to_thread(checked_bytes, p)
            fname = file_name or p.name
        else:
            raw = checked_bytes(file)
            fname = file_name or "file.bin"
        resp = await self._client._request_raw(
            "POST",
            f"/v1/accounts/{self._ident}/tl/upload-file",
            files={"file": (fname, raw, "application/octet-stream")},
        )
        with BinaryReader(resp.content) as reader:
            return reader.tgread_object()

    async def send_file(
        self,
        peer: Any,
        file: Union[str, Path, bytes, bytearray],
        *,
        file_name: Optional[str] = None,
        caption: Optional[str] = None,
        reply_to: Optional[int] = None,
        force_document: bool = False,
        voice_note: bool = False,
        video_note: bool = False,
    ) -> Dict[str, Any]:
        """Upload and send a local file or bytes through the Gateway."""
        if isinstance(file, (str, Path)):
            p = Path(file)
            raw = await asyncio.to_thread(checked_bytes, p)
            fname = file_name or p.name
        else:
            raw = checked_bytes(file)
            fname = file_name or "file.bin"
        form_data: Dict[str, Any] = {
            "peer": str(peer),
            "force_document": str(force_document).lower(),
            "voice_note": str(voice_note).lower(),
            "video_note": str(video_note).lower(),
        }
        if caption is not None:
            form_data["caption"] = caption
        if reply_to is not None:
            form_data["reply_to"] = str(reply_to)
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/send_file",
            data=form_data,
            files={"file": (fname, raw, "application/octet-stream")},
        )

    async def download_media(
        self, peer: Any, message_id: int
    ) -> Tuple[bytes, str, str]:
        """Return (content bytes, file name, MIME type). Choose a trusted destination directory."""
        resp = await self._client._request_raw(
            "POST",
            f"/v1/accounts/{self._ident}/ops/download_media",
            json={"peer": peer, "message_id": int(message_id)},
        )
        name = resp.headers.get("X-Filename", f"media_{message_id}.bin")
        disposition = resp.headers.get("content-disposition", "")
        if "filename*=UTF-8''" in disposition:
            name = unquote(
                disposition.split("filename*=UTF-8''", 1)[1].split(";", 1)[0]
            )
        name = Path(name.replace("\\", "/")).name
        if not name or name in {".", ".."} or not name.isprintable():
            raise GatewayError("Invalid media filename")
        mime = resp.headers.get("content-type", "application/octet-stream")
        return resp.content, name, mime

    @staticmethod
    def _read_upload_arg(
        src: Union[str, Path, bytes, bytearray],
        default_name: str,
    ) -> Tuple[bytes, str]:
        if isinstance(src, (str, Path)):
            p = Path(src)
            return checked_bytes(p), p.name
        return checked_bytes(src), default_name

    async def send_voice(
        self,
        peer: Any,
        source: Union[str, Path, bytes, bytearray],
        *,
        caption: str = "",
        parse_mode: Optional[str] = None,
        reply_to: Optional[int] = None,
        silent: bool = False,
        auto_convert: bool = True,
        bitrate: str = "64k",
        file_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Send audio as a voice note. Media conversion runs on the Gateway."""
        raw, detected_name = await asyncio.to_thread(
            self._read_upload_arg, source, "voice.mp3"
        )
        fname = file_name or detected_name
        form_data: Dict[str, Any] = {
            "peer": str(peer),
            "caption": caption,
            "silent": str(silent).lower(),
            "auto_convert": str(auto_convert).lower(),
            "bitrate": bitrate,
        }
        if parse_mode is not None:
            form_data["parse_mode"] = parse_mode
        if reply_to is not None:
            form_data["reply_to"] = str(reply_to)
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/send_voice",
            data=form_data,
            files={"file": (fname, raw, "application/octet-stream")},
        )

    async def send_video_note(
        self,
        peer: Any,
        source: Union[str, Path, bytes, bytearray],
        *,
        size: int = 384,
        max_duration: float = 60.0,
        mute: bool = False,
        crop_mode: str = "center",
        reply_to: Optional[int] = None,
        silent: bool = False,
        auto_convert: bool = True,
        file_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Send a round video note. Media conversion runs on the Gateway."""
        raw, detected_name = await asyncio.to_thread(
            self._read_upload_arg, source, "video.mp4"
        )
        fname = file_name or detected_name
        form_data: Dict[str, Any] = {
            "peer": str(peer),
            "size": str(size),
            "max_duration": str(max_duration),
            "mute": str(mute).lower(),
            "crop_mode": crop_mode,
            "silent": str(silent).lower(),
            "auto_convert": str(auto_convert).lower(),
        }
        if reply_to is not None:
            form_data["reply_to"] = str(reply_to)
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/ops/send_video_note",
            data=form_data,
            files={"file": (fname, raw, "application/octet-stream")},
        )

    # --- Channel Management, Auto-Chat Linking & Paid Stars Posts ---

    async def list_channels(self, *, only_admin: bool = True) -> List[Dict[str, Any]]:
        """List channels, restricted to administered channels by default."""
        return await self._client._request_json(
            "GET",
            f"/v1/accounts/{self._ident}/channels",
            params={"only_admin": str(only_admin).lower()},
        )

    async def get_channel_info(self, channel: Any) -> Dict[str, Any]:
        """Read the channel metadata visible to this account."""
        return await self._client._request_json(
            "GET", f"/v1/accounts/{self._ident}/channels/{channel}"
        )

    async def create_channel(
        self,
        title: str,
        *,
        about: str = "",
        username: Optional[str] = None,
        avatar: Union[Path, str, bytes, bytearray, None] = None,
        signatures: Optional[bool] = None,
        signature_profiles: Optional[bool] = None,
        noforwards: Optional[bool] = None,
        reactions: Optional[Union[str, Sequence[str]]] = None,
        paid_reactions: Optional[bool] = None,
        create_discussion_group: bool = False,
        discussion_group_title: Optional[str] = None,
        discussion_group_about: str = "",
        discussion_slow_mode_seconds: Optional[int] = None,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Create a channel. Persist operation_id before submitting."""
        with Uploads() as parts:
            fields = {
                "avatar": parts.add(avatar, "avatar.jpg"),
                "title": title,
                "about": about,
                "username": username,
                "signatures": signatures,
                "signature_profiles": signature_profiles,
                "noforwards": noforwards,
                "reactions": list(reactions)
                if isinstance(reactions, (list, tuple))
                else reactions,
                "paid_reactions": paid_reactions,
                "create_discussion_group": create_discussion_group,
                "discussion_group_title": discussion_group_title,
                "discussion_group_about": discussion_group_about,
                "discussion_slow_mode_seconds": discussion_slow_mode_seconds,
                "operation_id": operation_id,
            }
            return await self._client._send_fields(
                "POST", f"/accounts/{self._ident}/channels", fields, parts
            )

    async def update_channel(self, channel: Any, **fields: Any) -> Dict[str, Any]:
        """Update selected fields such as title, about, username or avatar. See ChannelUpdate."""
        with Uploads() as parts:
            if "avatar" in fields:
                fields["avatar"] = parts.add(fields["avatar"], "avatar.jpg")
            return await self._client._send_fields(
                "PATCH",
                f"/accounts/{self._ident}/channels/{channel}",
                fields,
                parts,
            )

    async def delete_channel(self, channel: Any) -> Dict[str, Any]:
        """Delete a channel. Verify the target and explicit authorization first."""
        return await self._client._request_json(
            "DELETE", f"/v1/accounts/{self._ident}/channels/{channel}"
        )

    async def create_and_link_discussion_group(
        self,
        channel: Any,
        *,
        title: Optional[str] = None,
        about: str = "",
        slow_mode_seconds: Optional[int] = None,
        join_to_send: Optional[bool] = None,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Create and link a Telegram discussion group. Persist operation_id before submitting."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/channels/{channel}/discussion",
            json={
                "title": title,
                "about": about,
                "slow_mode_seconds": slow_mode_seconds,
                "join_to_send": join_to_send,
                "operation_id": operation_id,
            },
        )

    async def link_discussion_group(self, channel: Any, group: Any) -> Dict[str, Any]:
        """Link an existing group to a channel."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/channels/{channel}/discussion",
            json={"group": group},
        )

    async def unlink_discussion_group(self, channel: Any) -> Dict[str, Any]:
        """Remove the discussion link from the channel."""
        return await self._client._request_json(
            "DELETE", f"/v1/accounts/{self._ident}/channels/{channel}/discussion"
        )

    async def publish_post(
        self,
        channel: Any,
        spec: Union[ChannelPostSpec, Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Publish or schedule a ChannelPostSpec. Put operation_id in the spec."""
        if isinstance(spec, dict):
            values = dict(spec)
            if isinstance(values.get("schedule_date"), str):
                values["schedule_date"] = datetime.fromisoformat(
                    values["schedule_date"]
                )
            spec = ChannelPostSpec(**values)
        with Uploads() as parts:
            metadata = PostPayload.encode(spec, parts)
            path = f"/accounts/{self._ident}/channels/{channel}/posts"
            if parts.files:
                # A v1 server never sees this as an immediate publication.
                return await self._client._request_json(
                    "POST",
                    "/v2" + path,
                    files=parts.files,
                    data={"metadata": metadata.model_dump_json()},
                )
            return await self._client._request_json(
                "POST",
                "/v1" + path,
                json=metadata.model_dump(exclude={"voice", "video_note", "media"}),
            )

    async def send_paid_post(
        self,
        channel: Any,
        media_items: Sequence[Union[PaidMediaItem, str, Path, bytes, bytearray]],
        stars_amount: int,
        *,
        caption: str = "",
        parse_mode: Optional[str] = "html",
        payload: Optional[str] = None,
        spoiler: bool = False,
        invert_media: bool = False,
        silent: bool = False,
        noforwards: bool = False,
        pin: bool = False,
        schedule_date: Optional[datetime] = None,
        entities: Optional[List[Any]] = None,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Publish paid media. Supply a price of 1 to 25000 Stars and an operation_id."""
        return await self.publish_post(
            channel,
            ChannelPostSpec(
                media=list(media_items),
                paid_stars=stars_amount,
                paid_payload=payload,
                text=caption,
                parse_mode=parse_mode,
                entities=entities,
                spoiler=spoiler,
                invert_media=invert_media,
                silent=silent,
                noforwards=noforwards,
                pin=pin,
                schedule_date=schedule_date,
                operation_id=operation_id,
            ),
        )

    async def edit_post(
        self,
        channel: Any,
        message_id: int,
        text: str,
        *,
        parse_mode: Optional[str] = "html",
        entities: Optional[Sequence[Dict[str, Any]]] = None,
        link_preview: bool = True,
        invert_media: bool = False,
        buttons: Optional[Sequence[Sequence[Dict[str, Any]]]] = None,
    ) -> Dict[str, Any]:
        """Modify an existing channel post by message ID."""
        return await self._client._request_json(
            "PATCH",
            f"/v1/accounts/{self._ident}/channels/{channel}/posts/{int(message_id)}",
            json={
                "text": text,
                "parse_mode": parse_mode,
                "entities": list(entities) if entities is not None else None,
                "link_preview": link_preview,
                "invert_media": invert_media,
                "buttons": buttons,
            },
        )

    async def delete_posts(
        self, channel: Any, message_ids: Sequence[int]
    ) -> Dict[str, Any]:
        """Delete channel posts by Telegram message IDs."""
        return await self._client._request_json(
            "DELETE",
            f"/v1/accounts/{self._ident}/channels/{channel}/posts",
            json={"message_ids": [int(m) for m in message_ids]},
        )

    async def pin_post(
        self,
        channel: Any,
        message_id: int,
        *,
        silent: bool = True,
        unpin: bool = False,
    ) -> Dict[str, Any]:
        """Pin a published message after it becomes available."""
        return await self._client._request_json(
            "POST",
            f"/v1/accounts/{self._ident}/channels/{channel}/posts/{int(message_id)}/pin",
            json={"silent": silent, "unpin": unpin},
        )

    async def list_posts(
        self,
        channel: Any,
        *,
        limit: int = 20,
        offset_id: int = 0,
    ) -> List[Dict[str, Any]]:
        """Read channel posts using the supplied pagination parameters."""
        return await self._client._request_json(
            "GET",
            f"/v1/accounts/{self._ident}/channels/{channel}/posts",
            params={"limit": limit, "offset_id": offset_id},
        )

    async def list_scheduled_posts(self, channel: Any) -> List[Dict[str, Any]]:
        """Read scheduled posts before deciding whether to submit another."""
        return await self._client._request_json(
            "GET",
            f"/v1/accounts/{self._ident}/channels/{channel}/posts/scheduled",
        )

    async def __call__(self, request: Any) -> Any:
        """Execute any arbitrary Telethon/Legithon ``TLRequest`` over the Foundry Gateway."""
        require_legithon()
        from telethon import utils

        from .tl_codec import decode_tl_result, encode_tl_request

        await request.resolve(self, utils)
        req_bytes = encode_tl_request(request)
        resp = await self._client._request_raw(
            "POST",
            f"/v1/accounts/{self._ident}/tl/invoke",
            content=req_bytes,
            headers={"Content-Type": "application/octet-stream"},
        )
        return decode_tl_result(request, resp.content)


_UNSET: Any = object()


class FoundryClient:
    """Async client SDK connecting any external Python project to Foundry Gateway."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8000",
        *,
        token: Optional[str] = None,
        project: Optional[str] = None,
        include_shared: bool = False,
        timeout: float = 60.0,
        transport: Optional[httpx.AsyncBaseTransport] = None,
        _shared_http: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.accounts = resources.Accounts(self)
        self.jobs = resources.Jobs(self)
        self.flows = resources.Flows(self)
        self.batches = resources.Batches(self)
        self.proxies = resources.Proxies(self)
        self.events = resources.Events(self)
        self.operations = resources.Operations(self)
        self.projects = resources.Projects(self)
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._project = project
        self._include_shared = include_shared
        self._timeout = timeout
        self._transport = transport
        if _shared_http is not None:
            self._http = _shared_http
            self._owns_http = False
        else:
            headers: Dict[str, str] = {}
            if token:
                headers["Authorization"] = f"Bearer {token}"
            self._http = httpx.AsyncClient(
                base_url=self._base_url,
                headers=headers,
                timeout=timeout,
                transport=transport,
            )
            self._owns_http = True

    @property
    def project(self) -> Optional[str]:
        """Default project filter for methods that support a scope."""
        return self._project

    @property
    def include_shared(self) -> bool:
        """Whether scoped selections also include shared records by default."""
        return self._include_shared

    def with_project(
        self,
        project: Optional[str],
        *,
        include_shared: Optional[bool] = None,
    ) -> "FoundryClient":
        """Return a scoped view sharing the same HTTP connection pool."""
        return FoundryClient(
            self._base_url,
            token=self._token,
            project=project,
            include_shared=self._include_shared
            if include_shared is None
            else include_shared,
            timeout=self._timeout,
            transport=self._transport,
            _shared_http=self._http,
        )

    def unscoped(self) -> "FoundryClient":
        """Return a global view seeing all projects and shared accounts."""
        return self.with_project(None, include_shared=False)

    def _effective_scope(
        self,
        project: Any = _UNSET,
        include_shared: Any = _UNSET,
        all_projects: bool = False,
    ) -> Tuple[Optional[str], bool]:
        if all_projects:
            return None, False
        eff_proj = self._project if project is _UNSET else project
        eff_shared = (
            self._include_shared if include_shared is _UNSET else bool(include_shared)
        )
        return eff_proj, eff_shared

    async def __aenter__(self) -> "FoundryClient":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Release the HTTP pool if this client owns it. Prefer async with."""
        if self._owns_http:
            await self._http.aclose()

    def account(
        self,
        identifier: Union[int, str],
        *,
        account_info: Optional[Dict[str, Any]] = None,
    ) -> RemoteAccountClient:
        """Return a Telethon-compatible remote handle for an account."""
        return RemoteAccountClient(self, identifier, account_info=account_info)

    async def _request_raw(
        self, method: str, path: str, **kwargs: Any
    ) -> httpx.Response:
        headers = dict(kwargs.pop("headers", {}))
        bypass_project = bool(kwargs.pop("bypass_project", False))
        requested_project = (kwargs.get("params") or {}).get("project")
        if (
            not bypass_project
            and self._project is not None
            and re.match(r"/v[12]/(?:accounts|jobs|bot-flows|operations)(?:/|$)", path)
            and requested_project in (None, self._project)
        ):
            headers["X-Foundry-Project"] = quote(self._project, safe="")
            headers["X-Foundry-Shared"] = str(int(self._include_shared))
        op_id = kwargs.pop("operation_id", None)
        if op_id is not None:
            if not re.fullmatch(r"[a-zA-Z0-9_-]{8,64}", op_id):
                raise ValueError("Invalid operation ID")
            headers["X-Operation-ID"] = op_id
        for attempt in range(3):
            try:
                resp = await self._http.request(method, path, headers=headers, **kwargs)
            except httpx.TransportError as exc:
                if method == "GET" and attempt < 2:
                    await asyncio.sleep(0.1 * 2**attempt)
                    continue
                if op_id:
                    raise errors.OutcomeUnknown(
                        "Check the operation receipt before repeating",
                        operation_id=op_id,
                    ) from exc
                raise
            if method == "GET" and resp.status_code in {502, 503, 504} and attempt < 2:
                await asyncio.sleep(0.1 * 2**attempt)
                continue
            if resp.status_code < 400:
                return resp
            try:
                body = resp.json()
            except ValueError:
                body = {}
            if not isinstance(body, dict):
                body = {}
            if isinstance(rpc := body.get("rpc_error"), dict):
                if rpc.get("error_type") == "FloodWaitError":
                    raise errors.FloodWait.from_payload(rpc)
                if has_legithon():
                    from .tl_codec import deserialize_rpc_error

                    raise deserialize_rpc_error(rpc)
                raise RemoteRPCError.from_payload(rpc)
            code = body.get("code") or body.get("detail")
            if not isinstance(code, str) or not re.fullmatch(
                r"[A-Za-z0-9_]{1,80}", code
            ):
                code = f"http_{resp.status_code}"
            kind = {
                401: errors.AuthenticationError,
                403: errors.AuthenticationError,
                404: errors.NotFound,
                400: errors.InvalidRequest,
                422: errors.InvalidRequest,
                409: errors.Conflict,
            }.get(resp.status_code, GatewayError)
            if code in {
                "AccountUnavailableError",
                "account_busy",
                "dialog_busy",
                "NoAvailableAccountError",
            }:
                kind = errors.AccountBusy
            if code == "outcome_unknown" or (op_id and resp.status_code >= 500):
                kind = errors.OutcomeUnknown
            raise kind(
                f"Gateway HTTP {resp.status_code}: {code}",
                status=resp.status_code,
                code=code,
                request_id=resp.headers.get("x-request-id"),
                operation_id=op_id,
                details=body.get("details"),
                retryable=body.get("retryable", False),
                retry_after=body.get("retry_after"),
            )
        raise GatewayError("Request retry budget exhausted")

    @classmethod
    def from_env(cls, **options: Any) -> "FoundryClient":
        """Read FOUNDRY_API_TOKEN and optional FOUNDRY_URL."""
        token = os.environ.get("FOUNDRY_API_TOKEN")
        if not token:
            raise ValueError("Set FOUNDRY_API_TOKEN")
        return cls(
            os.getenv("FOUNDRY_URL", "http://127.0.0.1:8000"), token=token, **options
        )

    async def ready(self) -> dict:
        """Check authentication, storage and background services."""
        return await self._request_json("GET", "/ready")

    async def diagnostics(self) -> dict:
        return await self._request_json("GET", "/v1/diagnostics")

    async def _request_json(self, method: str, path: str, **kwargs: Any) -> Any:
        resp = await self._request_raw(method, path, **kwargs)
        return resp.json()

    async def _dialog(self, aid: int, bot_id: int, owner: str, action: str) -> None:
        await self._request_json(
            "POST",
            f"/v1/accounts/id:{aid}/dialog/{action}",
            json={"owner": owner, "bot_id": bot_id},
        )

    async def health_ping(self) -> Dict[str, Any]:
        """Read the public /health endpoint. This does not verify the token or readiness."""
        return await self._request_json("GET", "/health")

    # --- Projects, Accounts & Batches ---

    async def list_projects(self) -> List[Dict[str, Any]]:
        """List projects across the Gateway regardless of the current view."""
        return await self._request_json("GET", "/v1/projects")

    async def list_accounts(
        self,
        *,
        batch: Optional[str] = None,
        project: Any = _UNSET,
        include_shared: Any = _UNSET,
        all_projects: bool = False,
        status: Optional[AccountStatus] = None,
        spam: Optional[SpamStatus] = None,
        tag: Optional[str] = None,
        after_id: int | None = None,
        limit: int | None = None,
        search: str | None = None,
    ) -> List[Dict[str, Any]]:
        """Return account dictionaries. For pagination supply limit (1–500) and the last id as after_id."""
        eff_proj, eff_shared = self._effective_scope(
            project, include_shared, all_projects
        )
        params: Dict[str, Any] = {}
        if search:
            params["search"] = search
        if after_id is not None:
            params["after_id"] = after_id
        if limit is not None:
            params["limit"] = limit
        if batch:
            params["batch"] = batch
        if eff_proj is not None:
            params["project"] = eff_proj
            if eff_shared:
                params["include_shared"] = "true"
        if status:
            params["status"] = status.value
        if spam:
            params["spam"] = spam.value
        if tag:
            params["tag"] = tag
        return await self._request_json(
            "GET", "/v1/accounts", params=params, bypass_project=all_projects
        )

    async def pick_account(
        self,
        *,
        batch: Optional[str] = None,
        project: Any = _UNSET,
        include_shared: Any = _UNSET,
        all_projects: bool = False,
        require_clean: bool = False,
        tag: Optional[str] = None,
    ) -> RemoteAccountClient:
        """Pick the least-recently-used unlocked eligible account in scope and return its client."""
        eff_proj, eff_shared = self._effective_scope(
            project, include_shared, all_projects
        )
        acc = await self._request_json(
            "POST",
            "/v1/accounts/pick",
            json={
                "batch": batch,
                "project": eff_proj,
                "include_shared": eff_shared,
                "require_clean": require_clean,
                "tag": tag,
            },
        )
        return self.account(acc["id"], account_info=acc)

    async def get_account(self, identifier: Union[int, str]) -> Dict[str, Any]:
        """Fetch one record by identifier. This direct lookup does not apply the project filter."""
        return await self._request_json(
            "GET", f"/v1/accounts/{_account_id(identifier)}"
        )

    async def delete_account(self, identifier: Union[int, str]) -> Dict[str, Any]:
        """Delete a Foundry account record. Verify the local ID first."""
        return await self._request_json(
            "DELETE", f"/v1/accounts/{_account_id(identifier)}"
        )

    async def assign_account_project(
        self,
        identifier: Union[int, str],
        project: Optional[str],
    ) -> Dict[str, Any]:
        """Change the project of one account."""
        return await self._request_json(
            "PATCH",
            f"/v1/accounts/{_account_id(identifier)}/project",
            json={"project": project},
        )

    async def import_accounts(
        self,
        source: Any,
        *,
        batch: Optional[str] = None,
        project: Any = _UNSET,
        passcode: str = "",
        target_os: Optional[str] = None,
        regenerate_profile: bool = False,
        auto_bind_proxy: bool = True,
        tags: Sequence[str] = (),
        duplicates: str = "skip",
        preview: bool = False,
    ) -> Dict[str, Any]:
        """Import authorized session strings via JSON. Use import_file for local paths."""
        eff_proj = self._project if project is _UNSET else project
        return await self._request_json(
            "POST",
            "/v1/accounts/import",
            json={
                "source": source,
                "duplicates": duplicates,
                "preview": preview,
                "batch": batch,
                "project": eff_proj,
                "passcode": passcode,
                "target_os": target_os,
                "regenerate_profile": regenerate_profile,
                "auto_bind_proxy": auto_bind_proxy,
                "tags": list(tags),
            },
        )

    async def import_file(
        self,
        path: Union[str, Path],
        *,
        batch: Optional[str] = None,
        project: Any = _UNSET,
        passcode: str = "",
        target_os: Optional[str] = None,
        regenerate_profile: bool = False,
        auto_bind_proxy: bool = True,
        tags: Sequence[str] = (),
        duplicates: str = "skip",
        preview: bool = False,
    ) -> Dict[str, Any]:
        """Upload an authorized local account package to the Gateway."""
        eff_proj = self._project if project is _UNSET else project
        p = Path(path)
        form: Dict[str, Any] = {
            "passcode": passcode,
            "duplicates": duplicates,
            "preview": str(preview).lower(),
            "regenerate_profile": str(regenerate_profile).lower(),
            "auto_bind_proxy": str(auto_bind_proxy).lower(),
            "tags": ",".join(tags),
        }
        if batch is not None:
            form["batch"] = batch
        if eff_proj is not None:
            form["project"] = eff_proj
        if target_os is not None:
            form["target_os"] = target_os
        return await self._request_json(
            "POST",
            "/v1/accounts/import/upload",
            data=form,
            files={
                "file": (
                    p.name,
                    await asyncio.to_thread(checked_bytes, p),
                    "application/octet-stream",
                )
            },
        )

    async def check_health(
        self,
        identifier: Union[int, str],
        *,
        check_spambot: bool = True,
        cleanup_spambot_dialog: bool = False,
    ) -> Dict[str, Any]:
        """Run an account check. The default may contact SpamBot."""
        return await self._request_json(
            "POST",
            f"/v1/accounts/{_account_id(identifier)}/health",
            json={
                "check_spambot": check_spambot,
                "cleanup_spambot_dialog": cleanup_spambot_dialog,
            },
        )

    async def check_health_batch(
        self,
        *,
        batch: Optional[str] = None,
        project: Any = _UNSET,
        include_shared: Any = _UNSET,
        all_projects: bool = False,
        account_ids: Optional[Sequence[int]] = None,
        concurrency: int = 5,
        check_spambot: bool = True,
        cleanup_spambot_dialog: bool = False,
    ) -> List[Dict[str, Any]]:
        """Check multiple accounts. Review the selection and concurrency before calling."""
        eff_proj, eff_shared = self._effective_scope(
            project, include_shared, all_projects
        )
        return await self._request_json(
            "POST",
            "/v1/accounts/health/batch",
            json={
                "batch": batch,
                "project": eff_proj,
                "include_shared": eff_shared,
                "account_ids": list(account_ids) if account_ids is not None else None,
                "concurrency": concurrency,
                "check_spambot": check_spambot,
                "cleanup_spambot_dialog": cleanup_spambot_dialog,
            },
        )

    async def _send_fields(
        self, method: str, path: str, data: dict, parts: Uploads
    ) -> Dict[str, Any]:
        if not parts.files:
            return await self._request_json(method, "/v1" + path, json=data)
        return await self._request_json(
            method,
            "/v2" + path,
            data={"metadata": json.dumps(data, allow_nan=False)},
            files=parts.files,
        )

    async def setup_profile(
        self, identifier: Union[int, str], spec: ProfileSpec
    ) -> Dict[str, Any]:
        """Apply a ProfileSpec. Local media is uploaded to the Gateway."""
        with Uploads() as parts:
            fields = _profile_spec_to_payload(spec, parts)
            return await self._send_fields(
                "POST", f"/accounts/{_account_id(identifier)}/profile", fields, parts
            )

    async def create_batch(
        self,
        name: str,
        *,
        project: Any = _UNSET,
        max_accounts_per_proxy: int = 3,
        proxy_country: Optional[str] = None,
        proxy_tags: Sequence[str] = (),
        geo_mode: str = "auto",
        description: str = "",
    ) -> Dict[str, Any]:
        """Create an account batch. The view's project is used when omitted."""
        eff_proj = self._project if project is _UNSET else project
        return await self._request_json(
            "POST",
            "/v1/batches",
            json={
                "name": name,
                "project": eff_proj,
                "max_accounts_per_proxy": max_accounts_per_proxy,
                "proxy_country": proxy_country,
                "proxy_tags": list(proxy_tags),
                "geo_mode": geo_mode,
                "description": description,
            },
        )

    async def list_batches(
        self,
        *,
        project: Any = _UNSET,
        include_shared: Any = _UNSET,
        all_projects: bool = False,
    ) -> List[Dict[str, Any]]:
        """List batches matching the effective project filters."""
        eff_proj, eff_shared = self._effective_scope(
            project, include_shared, all_projects
        )
        params: Dict[str, Any] = {}
        if eff_proj is not None:
            params["project"] = eff_proj
            if eff_shared:
                params["include_shared"] = "true"
        return await self._request_json(
            "GET", "/v1/batches", params=params, bypass_project=all_projects
        )

    async def assign_batch_project(
        self,
        batch: Union[int, str],
        project: Optional[str],
        *,
        cascade_accounts: bool = True,
    ) -> Dict[str, Any]:
        """Change the batch project. Check whether accounts will also move."""
        return await self._request_json(
            "PATCH",
            f"/v1/batches/{_batch_id(batch)}/project",
            json={"project": project, "cascade_accounts": cascade_accounts},
        )

    async def delete_batch(self, batch: Union[int, str]) -> Dict[str, Any]:
        """Delete a batch by name or local ID."""
        return await self._request_json("DELETE", f"/v1/batches/{_batch_id(batch)}")

    # --- Managed Proxy Pool CRUD ---

    async def add_proxy(
        self,
        proxy: Any,
        *,
        batch: Optional[str] = None,
        default_protocol: ProxyProtocol = ProxyProtocol.SOCKS5,
        country: Optional[str] = None,
        tags: Sequence[str] = (),
        max_accounts: int = 3,
    ) -> Dict[str, Any]:
        """Add one proxy. Keep connection credentials out of logs."""
        items = await self.import_proxies(
            [proxy],
            batch=batch,
            default_protocol=default_protocol,
            country=country,
            tags=tags,
            max_accounts=max_accounts,
        )
        return items[0]

    async def import_proxies(
        self,
        proxies: Union[str, Sequence[Any]],
        *,
        batch: Optional[str] = None,
        default_protocol: ProxyProtocol = ProxyProtocol.SOCKS5,
        country: Optional[str] = None,
        tags: Sequence[str] = (),
        max_accounts: int = 3,
    ) -> List[Dict[str, Any]]:
        """Import multiple proxies. Treat the source as sensitive."""
        src = list(proxies) if not isinstance(proxies, str) else [proxies]
        return await self._request_json(
            "POST",
            "/v1/proxies",
            json={
                "proxies": src,
                "batch": batch,
                "default_protocol": default_protocol.value,
                "country": country,
                "tags": list(tags),
                "max_accounts": max_accounts,
            },
        )

    async def list_proxies(
        self,
        *,
        status: Optional[ProxyStatus] = None,
        country: Optional[str] = None,
        tag: Optional[str] = None,
        batch: Optional[Union[int, str]] = None,
        after_id: int | None = None,
        limit: int | None = None,
    ) -> List[Dict[str, Any]]:
        """List proxy records. Credentials are redacted."""
        params: Dict[str, Any] = {}
        if after_id is not None:
            params["after_id"] = after_id
        if limit is not None:
            params["limit"] = limit
        if status:
            params["status"] = status.value
        if country:
            params["country"] = country
        if tag:
            params["tag"] = tag
        if batch is not None:
            params["batch"] = _batch_id(batch)
        return await self._request_json("GET", "/v1/proxies", params=params)

    async def get_proxy(self, proxy_id: int) -> Dict[str, Any]:
        """Fetch one proxy record by local ID."""
        return await self._request_json("GET", f"/v1/proxies/{proxy_id}")

    async def remove_proxy(
        self, proxy_id: int, *, reassign_accounts: bool = True
    ) -> Dict[str, Any]:
        """Remove a proxy. Account reassignment is enabled by default."""
        return await self._request_json(
            "DELETE",
            f"/v1/proxies/{proxy_id}",
            params={"reassign_accounts": str(reassign_accounts).lower()},
        )

    async def remove_dead_proxies(
        self, *, reassign_accounts: bool = True
    ) -> Dict[str, Any]:
        """Remove dead proxies. Account reassignment is enabled by default."""
        return await self._request_json(
            "DELETE",
            "/v1/proxies/dead",
            params={"reassign_accounts": str(reassign_accounts).lower()},
        )

    async def set_proxy_status(
        self, proxy_id: int, status: ProxyStatus
    ) -> Dict[str, Any]:
        """Change the proxy state using a ProxyStatus member."""
        return await self._request_json(
            "PATCH",
            f"/v1/proxies/{proxy_id}/status",
            json={"status": status.value},
        )

    async def check_proxies(
        self,
        *,
        proxy_ids: Optional[Sequence[int]] = None,
        concurrency: int = 20,
        target_host: str = "149.154.167.51",
        target_port: int = 443,
        timeout: float = 5.0,
        detect_geo: bool = True,
        force_geo: bool = False,
    ) -> List[Dict[str, Any]]:
        """Run network checks from the Gateway for the requested proxies."""
        return await self._request_json(
            "POST",
            "/v1/proxies/check",
            json={
                "proxy_ids": list(proxy_ids) if proxy_ids is not None else None,
                "concurrency": concurrency,
                "target_host": target_host,
                "target_port": target_port,
                "timeout": timeout,
                "detect_geo": detect_geo,
                "force_geo": force_geo,
            },
        )

    async def assign_batch_proxies(
        self,
        batch: Union[int, str],
        *,
        proxy_ids: Optional[Sequence[int]] = None,
        accounts_per_proxy: Optional[int] = None,
        replace_existing: bool = False,
    ) -> Dict[str, Any]:
        """Assign proxies to accounts in a batch."""
        return await self._request_json(
            "POST",
            f"/v1/batches/{_batch_id(batch)}/proxies/assign",
            json={
                "proxy_ids": list(proxy_ids) if proxy_ids is not None else None,
                "accounts_per_proxy": accounts_per_proxy,
                "replace_existing": replace_existing,
            },
        )

    async def rotate_account_proxy(
        self, identifier: Union[int, str], *, reason: str = ""
    ) -> Dict[str, Any]:
        """Change the proxy assigned to an account."""
        return await self._request_json(
            "POST",
            f"/v1/accounts/{_account_id(identifier)}/proxy/rotate",
            json={"reason": reason},
        )

    # --- Batch Chat Joiner & Scheduled Jobs ---

    async def join_chats_batch(
        self,
        targets: Union[Sequence[str], Dict[int, Sequence[str]]],
        *,
        account_ids: Optional[Sequence[int]] = None,
        batch: Optional[str] = None,
        project: Any = _UNSET,
        include_shared: Any = _UNSET,
        all_projects: bool = False,
        require_clean: bool = False,
        config: Optional[Union[BatchJoinConfig, Dict[str, Any]]] = None,
        background: bool = True,
        operation_id: str | None = None,
    ) -> Dict[str, Any]:
        """Start a campaign for the selected accounts. Record operation_id before submitting."""
        eff_proj, eff_shared = self._effective_scope(
            project, include_shared, all_projects
        )
        if isinstance(config, BatchJoinConfig):
            cfg_payload: Dict[str, Any] = asdict(config)
        elif config is not None:
            cfg_payload = dict(config)
        else:
            cfg_payload = {}
        body: Dict[str, Any] = {
            "account_ids": list(account_ids) if account_ids is not None else None,
            "batch": batch,
            "project": eff_proj,
            "include_shared": eff_shared,
            "require_clean": require_clean,
            "config": cfg_payload,
            "background": background,
        }
        if isinstance(targets, dict):
            body["targets_by_account"] = {str(k): list(v) for k, v in targets.items()}
        else:
            body["targets"] = list(targets)
        return await self._submit_campaign(
            "/v1/joins/batch", body, background, operation_id
        )

    async def _submit_campaign(
        self,
        path: str,
        body: dict[str, Any],
        background: bool,
        operation_id: str | None,
        single: bool = False,
    ) -> dict[str, Any]:
        cid = operation_id or uuid.uuid4().hex
        body.update(background=True, operation_id=cid)
        try:
            try:
                entry = await self._request_json("POST", path, json=body)
            except httpx.TransportError:
                # The very same operation ID also protects a lost acknowledgement.
                entry = await self._request_json("POST", path, json=body)
            if background:
                return entry
            while entry["status"] in ("running", "cancelling"):
                await asyncio.sleep(0.25)
                entry = await self.get_join_campaign(cid)
        except httpx.TransportError as exc:
            raise GatewayError(
                f"Unknown campaign result. Query operation {cid}"
            ) from exc
        result = entry.get("result")
        if not result or entry["status"] in ("interrupted", "unconfirmed"):
            raise GatewayError(f"Campaign {cid} ended with status {entry['status']}")
        if single:
            if not result["reports"]:
                raise GatewayError(f"Campaign {cid} has no eligible account or targets")
            return result["reports"][0]
        return result

    async def list_join_campaigns(self) -> List[Dict[str, Any]]:
        """Read retained campaigns, including incomplete operations."""
        return await self._request_json("GET", "/v1/joins/campaigns")

    async def get_join_campaign(self, campaign_id: str) -> Dict[str, Any]:
        """Read campaign status using the original operation_id."""
        return await self._request_json("GET", f"/v1/joins/campaigns/{campaign_id}")

    async def cancel_join_campaign(self, campaign_id: str) -> Dict[str, Any]:
        """Request cancellation. Completed actions are not undone."""
        return await self._request_json(
            "POST", f"/v1/joins/campaigns/{campaign_id}/cancel"
        )

    async def schedule_job(
        self,
        job_type: str,
        run_at: Optional[Union[datetime, str]] = None,
        *,
        account_id: Optional[int] = None,
        batch_id: Optional[int] = None,
        project: Any = _UNSET,
        payload: Optional[Dict[str, Any]] = None,
        max_attempts: int = 5,
        dedupe_pending: bool = False,
    ) -> Dict[str, Any]:
        """Schedule a server job. Use a timezone-aware run_at."""
        eff_proj = self._project if project is _UNSET else project
        run_str = (
            (run_at if run_at.tzinfo else run_at.replace(tzinfo=timezone.utc))
            .astimezone(timezone.utc)
            .isoformat()
            if isinstance(run_at, datetime)
            else run_at
        )
        return await self._request_json(
            "POST",
            "/v1/jobs",
            json={
                "job_type": job_type,
                "run_at": run_str,
                "account_id": account_id,
                "batch_id": batch_id,
                "project": eff_proj,
                "payload": payload or {},
                "max_attempts": max_attempts,
                "dedupe_pending": dedupe_pending,
            },
        )

    async def list_jobs(
        self,
        *,
        status: Optional[str] = None,
        job_type: Optional[str] = None,
        account_id: Optional[int] = None,
        project: Any = _UNSET,
        all_projects: bool = False,
        limit: int = 100,
        after_id: int | None = None,
    ) -> List[Dict[str, Any]]:
        """List server jobs. Public job records omit payload, result and last_error."""
        eff_proj, _ = self._effective_scope(project, False, all_projects)
        params: Dict[str, Any] = {"limit": limit}
        if after_id is not None:
            params["after_id"] = after_id
        if status is not None:
            params["status"] = status
        if job_type is not None:
            params["job_type"] = job_type
        if account_id is not None:
            params["account_id"] = account_id
        if eff_proj is not None:
            params["project"] = eff_proj
        return await self._request_json(
            "GET", "/v1/jobs", params=params, bypass_project=all_projects
        )

    async def get_job(self, job_id: int) -> Dict[str, Any]:
        """Read one job's public status by local ID."""
        return await self._request_json("GET", f"/v1/jobs/{job_id}")

    async def cancel_job(self, job_id: int) -> Dict[str, Any]:
        """Request cancellation of a scheduled job."""
        return await self._request_json("POST", f"/v1/jobs/{job_id}/cancel")

    async def list_bot_flows(
        self,
        *,
        account_id: Optional[int] = None,
        project: Any = _UNSET,
        status: Optional[str] = None,
        limit: int = 100,
        after_id: str | None = None,
    ) -> List[Dict[str, Any]]:
        """List durable Gateway-side bot flow runs."""
        eff_proj, _ = self._effective_scope(project, False, False)
        params: Dict[str, Any] = {"limit": limit}
        if after_id is not None:
            params["after_id"] = after_id
        if account_id is not None:
            params["account_id"] = account_id
        if eff_proj is not None:
            params["project"] = eff_proj
        if status is not None:
            params["status"] = status
        return await self._request_json("GET", "/v1/bot-flows", params=params)

    async def get_bot_flow(self, run_id: str) -> Dict[str, Any]:
        """Read a durable bot flow run by its ID."""
        return await self._request_json("GET", f"/v1/bot-flows/{run_id}")

    async def cancel_bot_flow(self, run_id: str) -> Dict[str, Any]:
        """Cancel a pending or active bot flow run."""
        return await self._request_json("POST", f"/v1/bot-flows/{run_id}/cancel")

    async def get_flow(self, run_id: str) -> dict:
        """Read a run by its stable request ID."""
        return await self.get_bot_flow(run_id)

    async def flow_events(self, run_id: str) -> list[dict]:
        """Read persisted step transitions without message content."""
        return await self._request_json("GET", f"/v1/bot-flows/{run_id}/events")

    async def wait_for_flow(
        self, run_id: str, *, timeout: float = 60, poll_interval: float = 0.25
    ) -> dict:
        """Await a terminal state. Local timeout leaves the server run intact."""
        if not all(math.isfinite(v) and v > 0 for v in (timeout, poll_interval)):
            raise ValueError("Expected positive finite durations")
        async with asyncio.timeout(timeout):
            while True:
                result = await self.get_bot_flow(run_id)
                if result["status"] not in (
                    "pending",
                    "scheduled",
                    "running",
                    "waiting",
                ):
                    return result
                await asyncio.sleep(poll_interval)

    # --- Plugins ---

    async def list_plugins(self) -> List[Dict[str, Any]]:
        """List installed Gateway plugins."""
        return await self._request_json("GET", "/v1/plugins")

    async def list_actions(self) -> List[Dict[str, Any]]:
        """Discover Gateway plugin actions before invoking one."""
        return await self._request_json("GET", "/v1/plugins/actions")

    async def run_plugin_action(
        self,
        action_name: str,
        account: Union[int, str],
        params: Optional[Dict[str, Any]] = None,
        *,
        connect: bool = True,
    ) -> Dict[str, Any]:
        """Run a plugin action for one account. Side effects depend on the plugin."""
        return await self._request_json(
            "POST",
            f"/v1/plugins/actions/{action_name}/run",
            json={"account": account, "params": params or {}, "connect": connect},
        )

    async def run_plugin_action_batch(
        self,
        action_name: str,
        *,
        batch: Optional[str] = None,
        project: Any = _UNSET,
        include_shared: Any = _UNSET,
        all_projects: bool = False,
        account_ids: Optional[Sequence[int]] = None,
        params: Optional[Dict[str, Any]] = None,
        concurrency: int = 5,
        require_clean: bool = False,
    ) -> List[Dict[str, Any]]:
        """Run a plugin action for a selection of accounts."""
        eff_proj, eff_shared = self._effective_scope(
            project, include_shared, all_projects
        )
        return await self._request_json(
            "POST",
            f"/v1/plugins/actions/{action_name}/run-batch",
            json={
                "batch": batch,
                "project": eff_proj,
                "include_shared": eff_shared,
                "account_ids": list(account_ids) if account_ids is not None else None,
                "params": params or {},
                "concurrency": concurrency,
                "require_clean": require_clean,
            },
        )

    # --- Events & Live Subscriptions ---

    async def start_listening(
        self, identifier: Union[int, str], *, owner: str | None = None
    ) -> Dict[str, Any]:
        """Start Telegram update collection for the selected account on the Gateway."""
        return await self._request_json(
            "POST",
            f"/v1/accounts/{_account_id(identifier)}/listen/start",
            params={"owner": owner} if owner else {},
        )

    async def stop_listening(
        self, identifier: Union[int, str], *, owner: str | None = None
    ) -> Dict[str, Any]:
        """Release one listener owner. Other active owners stay subscribed."""
        return await self._request_json(
            "POST",
            f"/v1/accounts/{_account_id(identifier)}/listen/stop",
            params={"owner": owner} if owner else {},
        )

    async def list_listening(self) -> List[int]:
        """List the local account IDs with active Telegram listeners."""
        data = await self._request_json("GET", "/v1/accounts/listening")
        return list(data.get("account_ids") or [])

    async def emit_event(
        self,
        event_type: str,
        *,
        account_id: Optional[int] = None,
        batch_id: Optional[int] = None,
        project: Any = _UNSET,
        proxy_id: Optional[int] = None,
        data: Optional[Dict[str, Any]] = None,
    ) -> FoundryEvent:
        """Emit an application event with a custom. prefix. Do not include secrets."""
        eff_proj = self._project if project is _UNSET else project
        payload = await self._request_json(
            "POST",
            "/v1/events/emit",
            json={
                "type": event_type,
                "account_id": account_id,
                "batch_id": batch_id,
                "project": eff_proj,
                "proxy_id": proxy_id,
                "data": data or {},
            },
        )
        return FoundryEvent.from_dict(payload)

    async def event_history(
        self,
        *,
        patterns: Sequence[str] = ("*",),
        account_id: Optional[int] = None,
        batch_id: Optional[int] = None,
        project: Any = _UNSET,
        all_projects: bool = False,
        since_id: int = 0,
        limit: int = 100,
    ) -> List[FoundryEvent]:
        """Read buffered events newer than since_id. Pass a sequence of patterns, e.g. ("custom.*",)."""
        eff_proj, _ = self._effective_scope(project, False, all_projects)
        params: Dict[str, Any] = {
            "patterns": patterns if isinstance(patterns, str) else ",".join(patterns),
            "since_id": since_id,
            "limit": limit,
        }
        if account_id is not None:
            params["account_id"] = account_id
        if batch_id is not None:
            params["batch_id"] = batch_id
        if eff_proj is not None:
            params["project"] = eff_proj
        rows = await self._request_json("GET", "/v1/events/history", params=params)
        return [FoundryEvent.from_dict(r) for r in rows]

    async def subscribe_sse(
        self,
        patterns: Union[str, Sequence[str]] = ("*",),
        *,
        account_id: Optional[int] = None,
        batch_id: Optional[int] = None,
        project: Any = _UNSET,
        all_projects: bool = False,
        since_id: int = 0,
    ) -> AsyncIterator[FoundryEvent]:
        """Subscribe to real-time Gateway events over HTTP Server-Sent Events."""
        eff_proj, _ = self._effective_scope(project, False, all_projects)
        pats = (patterns,) if isinstance(patterns, str) else tuple(patterns)
        params: Dict[str, Any] = {"patterns": ",".join(pats), "since_id": since_id}
        if account_id is not None:
            params["account_id"] = account_id
        if batch_id is not None:
            params["batch_id"] = batch_id
        if eff_proj is not None:
            params["project"] = eff_proj

        async with self._http.stream(
            "GET", "/v1/events/stream", params=params, timeout=None
        ) as resp:
            if resp.status_code >= 400:
                await resp.aread()
                raise GatewayError(f"SSE error HTTP {resp.status_code}: {resp.text}")
            async for line in resp.aiter_lines():
                if not line or line.startswith(":") or not line.startswith("data:"):
                    continue
                raw_json = line[5:].strip()
                if raw_json:
                    yield FoundryEvent.from_dict(json.loads(raw_json))

    async def subscribe(
        self,
        patterns: Union[str, Sequence[str]] = ("*",),
        *,
        account_id: Optional[int] = None,
        batch_id: Optional[int] = None,
        project: Any = _UNSET,
        all_projects: bool = False,
        since_id: int = 0,
    ) -> AsyncIterator[FoundryEvent]:
        """Subscribe to real-time Gateway events (WebSocket over network, SSE for ASGI transport)."""
        if self._transport is not None:
            async for ev in self.subscribe_sse(
                patterns,
                account_id=account_id,
                batch_id=batch_id,
                project=project,
                all_projects=all_projects,
                since_id=since_id,
            ):
                yield ev
            return

        eff_proj, _ = self._effective_scope(project, False, all_projects)
        pats = (patterns,) if isinstance(patterns, str) else tuple(patterns)
        params: Dict[str, Any] = {"patterns": ",".join(pats), "since_id": since_id}
        if account_id is not None:
            params["account_id"] = account_id
        if batch_id is not None:
            params["batch_id"] = batch_id
        if eff_proj is not None:
            params["project"] = eff_proj

        if self._base_url.startswith("https://"):
            ws_base = "wss://" + self._base_url[8:]
        elif self._base_url.startswith("http://"):
            ws_base = "ws://" + self._base_url[7:]
        else:
            ws_base = self._base_url

        ws_url = f"{ws_base}/v1/events/ws?{urlencode(params)}"
        headers = {"Authorization": f"Bearer {self._token}"} if self._token else None
        async with websockets.connect(ws_url, additional_headers=headers) as ws:
            try:
                async for raw in ws:
                    yield FoundryEvent.from_dict(json.loads(raw))
            except websockets.ConnectionClosedOK:
                return
            finally:
                with contextlib.suppress(Exception):
                    await ws.close()
