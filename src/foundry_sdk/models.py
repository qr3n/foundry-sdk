import math
import base64
import binascii
import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union


@dataclass(frozen=True)
class BirthdaySpec:
    day: int
    month: int
    year: Optional[int] = None


@dataclass
class PersonalChannelSpec:
    """Auto-create and pin a personal channel if the account doesn't have one yet."""

    title: str
    about: str = ""
    username: Optional[str] = None
    auto_username: bool = True
    avatar: Optional[Union[Path, str, bytes]] = None
    initial_posts: List[str] = field(default_factory=list)


@dataclass
class MusicSpec:
    """Audio track to upload or reference and pin to the account's profile."""

    file: Optional[Union[Path, str, bytes]] = None
    title: Optional[str] = None
    performer: Optional[str] = None
    duration: int = 180
    file_name: Optional[str] = None
    mime_type: str = "audio/mpeg"
    message_link: Optional[str] = None
    from_peer: Optional[Union[str, int]] = None
    message_id: Optional[int] = None
    document: Any = None


@dataclass
class ProfileSpec:
    """Declarative full profile setup specification."""

    first_name: Optional[str] = None
    last_name: Optional[str] = None
    bio: Optional[str] = None
    username: Optional[str] = None
    avatar: Optional[Union[Path, str, bytes]] = None
    avatar_video: Optional[Union[Path, str, bytes]] = None
    video_start_ts: Optional[float] = None
    fallback_avatar: Optional[Union[Path, str, bytes]] = None
    delete_existing_avatars: bool = False
    birthday: Optional[BirthdaySpec] = None
    clear_birthday: bool = False
    personal_channel: Optional[Union[str, int, Any]] = None
    create_personal_channel: Optional[PersonalChannelSpec] = None
    unpin_personal_channel: bool = False
    music: Optional[Union[MusicSpec, List[MusicSpec]]] = None
    clear_saved_music: bool = False
    emoji_status_document_id: Optional[int] = None
    emoji_status_until: Optional[int] = None
    clear_emoji_status: bool = False
    privacy: Optional[Dict[str, str]] = None
    step_delay: Tuple[float, float] = (0.2, 0.6)


@dataclass
class FoundryEvent:
    """Unified event emitted by Foundry core, Telegram update listeners, or plugins."""

    id: int
    type: str
    timestamp: str
    account_id: Optional[int] = None
    batch_id: Optional[int] = None
    project: Optional[str] = None
    proxy_id: Optional[int] = None
    data: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "type": self.type,
            "timestamp": self.timestamp,
            "account_id": self.account_id,
            "batch_id": self.batch_id,
            "project": self.project,
            "proxy_id": self.proxy_id,
            "data": dict(self.data),
        }

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "FoundryEvent":
        return cls(
            id=int(payload["id"]),
            type=str(payload["type"]),
            timestamp=str(payload["timestamp"]),
            account_id=int(payload["account_id"])
            if payload.get("account_id") is not None
            else None,
            batch_id=int(payload["batch_id"])
            if payload.get("batch_id") is not None
            else None,
            project=str(payload["project"])
            if payload.get("project") is not None
            else None,
            proxy_id=int(payload["proxy_id"])
            if payload.get("proxy_id") is not None
            else None,
            data=dict(payload.get("data") or {}),
        )


@dataclass(frozen=True)
class BotButton:
    """A normalized Telegram bot button returned by Gateway operations."""

    row: int
    col: int
    text: str
    type: str = "reply"
    url: Optional[str] = None
    data_b64: Optional[str] = None

    @property
    def stable_key(self) -> str:
        """Opaque content identity independent of button position."""
        return hashlib.sha256(
            json.dumps([self.type, self.text, self.data_b64, self.url]).encode()
        ).hexdigest()

    @property
    def data(self) -> Optional[bytes]:
        """Decode callback data when the button carries it."""
        if self.data_b64 is None:
            return None
        try:
            return base64.b64decode(self.data_b64, validate=True)
        except (ValueError, binascii.Error):
            return None

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "BotButton":
        return cls(
            row=int(payload.get("row", 0)),
            col=int(payload.get("col", 0)),
            text=str(payload.get("text") or ""),
            type="callback"
            if payload.get("type") == "inline"
            else str(payload.get("type") or "reply"),
            url=str(payload["url"]) if payload.get("url") is not None else None,
            data_b64=str(payload["data_b64"])
            if payload.get("data_b64") is not None
            else None,
        )


@dataclass(frozen=True)
class BotMessage:
    """Serializable message view used by bot conversations and menu inspection."""

    message_id: Optional[int]
    chat_id: Optional[int]
    sender_id: Optional[int]
    text: str
    date: Optional[str] = None
    out: bool = False
    reply_to_msg_id: Optional[int] = None
    has_media: bool = False
    media_type: Optional[str] = None
    buttons: Tuple[Tuple[BotButton, ...], ...] = ()
    is_private: bool = False
    is_group: bool = False
    is_channel: bool = False
    mentioned: bool = False

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "BotMessage":
        rows = tuple(
            tuple(BotButton.from_dict(button) for button in row)
            for row in (payload.get("buttons") or [])
        )
        return cls(
            message_id=int(payload["message_id"])
            if payload.get("message_id") is not None
            else None,
            chat_id=int(payload["chat_id"])
            if payload.get("chat_id") is not None
            else None,
            sender_id=int(payload["sender_id"])
            if payload.get("sender_id") is not None
            else None,
            text=str(payload.get("text") or ""),
            date=str(payload["date"]) if payload.get("date") is not None else None,
            out=bool(payload.get("out", False)),
            reply_to_msg_id=(
                int(payload["reply_to_msg_id"])
                if payload.get("reply_to_msg_id") is not None
                else None
            ),
            has_media=bool(payload.get("has_media", False)),
            media_type=str(payload["media_type"])
            if payload.get("media_type") is not None
            else None,
            buttons=rows,
            is_private=bool(payload.get("is_private", False)),
            is_group=bool(payload.get("is_group", False)),
            is_channel=bool(payload.get("is_channel", False)),
            mentioned=bool(payload.get("mentioned", False)),
        )

    def all_buttons(self) -> Tuple[BotButton, ...]:
        """Flatten the button grid in row-major order."""
        return tuple(button for row in self.buttons for button in row)

    def find_button(
        self,
        *,
        label: Optional[str] = None,
        label_regex: Optional[str] = None,
        row: Optional[int] = None,
        col: Optional[int] = None,
        index: Optional[int] = None,
        data: str | bytes | None = None,
        data_b64: str | None = None,
        button_type: str | None = None,
    ) -> BotButton:
        """Match exactly one selector, optionally restricted to one button type."""
        from .flow_spec import matches, validate_selector

        validate_selector(locals())
        if data_b64 is not None:
            data = base64.b64decode(data_b64, validate=True)
        if isinstance(data, str):
            data = data.encode()
        if button_type == "inline":
            button_type = "callback"
        buttons = [
            b
            for pos, b in enumerate(self.all_buttons())
            if (button_type is None or b.type == button_type)
            and (
                (row, col) == (b.row, b.col)
                or index == pos
                or label == b.text
                or (label_regex is not None and matches(label_regex, b.text))
                or (data is not None and data == b.data)
            )
        ]
        if not buttons:
            from .errors import ButtonNotFound

            raise ButtonNotFound("No bot button matched the selector")
        if len(buttons) > 1:
            from .errors import AmbiguousButton

            raise AmbiguousButton("Bot button selector matched more than once")
        return buttons[0]


@dataclass(frozen=True)
class BotMenuSnapshot:
    """Messages and buttons observed in a bot chat at one point in time."""

    bot: Any
    messages: Tuple[BotMessage, ...]

    @property
    def buttons(self) -> Tuple[BotButton, ...]:
        return tuple(button for message in self.messages for button in message.all_buttons())


def _validate_delay(pair: Sequence[float]) -> None:
    if len(pair) != 2 or not (0 <= pair[0] <= pair[1] and math.isfinite(pair[1])):
        raise ValueError("Invalid delay range")


@dataclass
class JoinConfig:
    """Anti-fraud configuration for per-account chat/channel joining."""

    join_delay: Tuple[float, float] = (60.0, 180.0)
    break_every: Optional[Tuple[int, int]] = (4, 6)
    break_duration: Tuple[float, float] = (180.0, 420.0)
    shuffle_targets: bool = True
    humanize: bool = True
    humanize_delay: Tuple[float, float] = (2.0, 6.0)
    mute_after_join: bool = True
    archive_after_join: bool = False
    random_reaction_chance: float = 0.0
    daily_join_limit: Optional[int] = 20
    max_flood_sleep: int = 120
    preflight_check: bool = False
    stop_on_peer_flood: bool = True

    def validate(self) -> None:
        for interval in (self.join_delay, self.break_duration, self.humanize_delay):
            _validate_delay(interval)
        if self.break_every is not None:
            _validate_delay(self.break_every)
            if any(type(n) is not int or n < 1 for n in self.break_every):
                raise ValueError("Invalid break interval")
        if self.daily_join_limit is not None and (type(self.daily_join_limit) is not int or self.daily_join_limit < 1):
            raise ValueError("Invalid daily limit")
        if not 0 <= self.random_reaction_chance <= 1 or self.max_flood_sleep < 0:
            raise ValueError("Invalid join configuration")


@dataclass
class BatchJoinConfig:
    """Configuration for multi-account chat/channel join campaigns."""

    mode: str = "all"
    sample_size: Optional[int] = None
    concurrency: int = 3
    account_start_jitter: Tuple[float, float] = (5.0, 30.0)
    preflight_check: bool = True
    join_config: JoinConfig = field(default_factory=JoinConfig)

    def validate(self, account_ids: Sequence[int]) -> None:
        self.join_config.validate()
        _validate_delay(self.account_start_jitter)
        if self.mode not in {"all", "sample", "shard"}:
            raise ValueError("Unknown join mode")
        if self.sample_size is not None and (type(self.sample_size) is not int or self.sample_size < 1):
            raise ValueError("Invalid sample_size")
        if self.concurrency < 1 or len(account_ids) != len(set(account_ids)):
            raise ValueError("Invalid concurrency or duplicate IDs")
        if any(type(i) is not int or i <= 0 for i in account_ids):
            raise ValueError("Invalid account ID")


@dataclass
class PaidMediaItem:
    """Single photo or video item inside a Telegram Stars paid media post."""

    media: Union[Path, str, bytes, bytearray]
    media_type: str = "auto"  # "auto" | "photo" | "video"
    spoiler: bool = False
    file_name: Optional[str] = None
    thumb: Optional[Union[Path, str, bytes, bytearray]] = None
    duration: Optional[int] = None
    width: Optional[int] = None
    height: Optional[int] = None


@dataclass
class ChannelPostSpec:
    """Unified channel post specification supporting rich formatting, media, circles, voice, and Stars paywalls."""

    text: str = ""
    parse_mode: Optional[str] = "html"
    entities: Optional[List[Any]] = None
    media: Optional[Union[Path, str, bytes, bytearray, PaidMediaItem, List[Union[Path, str, bytes, bytearray, PaidMediaItem]]]] = None
    media_type: str = "auto"
    voice: Optional[Union[Path, str, bytes, bytearray]] = None
    video_note: Optional[Union[Path, str, bytes, bytearray]] = None
    video_note_size: int = 384
    video_note_mute: bool = False
    paid_stars: Optional[int] = None
    paid_media: Optional[List[PaidMediaItem]] = None
    paid_payload: Optional[str] = None
    spoiler: bool = False
    invert_media: bool = False
    link_preview: bool = True
    silent: bool = False
    noforwards: bool = False
    pin: bool = False
    schedule_date: Optional[datetime] = None
    buttons: Optional[List[List[Dict[str, Any]]]] = None

    operation_id: str | None = None

    def validate(self) -> None:
        """Check the whole operation before the first upload or Telegram call."""
        sources = (self.media, self.paid_media, self.voice, self.video_note)
        if sum(source is not None for source in sources) > 1:
            raise ValueError("Choose only one media source")
        if self.paid_media is not None and self.paid_stars is None:
            raise ValueError("Paid media requires a price")
        if self.paid_stars is not None:
            if type(self.paid_stars) is not int or not 1 <= self.paid_stars <= 25000:
                raise ValueError("Invalid Stars amount")
            if self.paid_media is None and self.media is None:
                raise ValueError("Paid media is missing")
        items = self.paid_media if self.paid_media is not None else self.media
        if isinstance(items, list) and not 1 <= len(items) <= 10:
            raise ValueError("Provide 1 to 10 media items")
        if self.buttons and (self.paid_stars is not None or self.voice is not None
                             or self.video_note is not None or isinstance(items, list) and len(items) > 1):
            raise ValueError("This post type does not support buttons")
        if self.video_note is not None and (self.text or self.entities):
            raise ValueError("Video notes do not support captions")
        if self.schedule_date is not None:
            if not isinstance(self.schedule_date, datetime) or self.schedule_date.utcoffset() is None:
                raise ValueError("schedule_date must include a timezone")
            if self.pin:
                raise ValueError("Pin only after the scheduled post is published")
