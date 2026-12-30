"""Versioned Gateway payloads. File references are local to a single multipart request."""

from contextlib import ExitStack
from dataclasses import fields
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from ._optional import require_legithon
from .files import MAX_MEDIA_BYTES
from .models import ChannelPostSpec, PaidMediaItem


class Payload(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True, allow_inf_nan=False)


class Uploads(ExitStack):
    """Keep local files open only for the lifetime of the HTTP request."""

    def __init__(self) -> None:
        super().__init__()
        self.remaining=MAX_MEDIA_BYTES
        self.files: list[tuple[str, tuple[str, Any, str]]] = []

    def add(self, source: Any, name: str = "media.bin") -> int | None:
        if source is None:
            return None
        if isinstance(source, (Path, str)):
            path = Path(source)
            name = path.name
            self.remaining-=path.stat().st_size
            data = self.enter_context(path.open("rb"))
        elif isinstance(source, (bytes, bytearray)):
            self.remaining-=len(source)
            data = bytes(source)
        else:
            raise ValueError("Expected bytes or a local file")
        if self.remaining<0:
            raise ValueError("Attachments exceed 64 MiB")
        self.files.append(("files", (name, data, "application/octet-stream")))
        return len(self.files) - 1


class Attachments:
    """Consume each uploaded file exactly once. No user-supplied path reaches the server."""

    def __init__(self, data: list[bytes] | None = None) -> None:
        self._data = dict(enumerate(data or []))

    def take(self, index: int | None) -> bytes | None:
        if index is None:
            return None
        if type(index) is not int or index not in self._data:
            raise ValueError("Invalid or repeated attachment index")
        return self._data.pop(index)

    def finish(self) -> None:
        if self._data:
            raise ValueError("Unreferenced files in the request")


class PostItem(Payload):
    media: int
    thumb: int | None = None
    media_type: Literal["auto", "video", "photo", "document"] = "auto"
    file_name: str | None = None
    spoiler: bool = False
    duration: int | None = Field(default=None, ge=0)
    width: int | None = Field(default=None, gt=0)
    height: int | None = Field(default=None, gt=0)


class PostPayload(Payload):
    operation_id: str | None = Field(default=None, pattern=r"^[a-zA-Z0-9_-]{8,64}$")
    text: str = ""
    parse_mode: str | None = "html"
    entities: list[dict[str, Any]] | None = None
    media: list[PostItem] | None = Field(default=None, min_length=1, max_length=10)
    media_type: Literal["auto", "video", "photo", "document"] = "auto"
    voice: int | None = None
    video_note: int | None = None
    video_note_size: int = Field(default=384, gt=0)
    video_note_mute: bool = False
    paid_stars: int | None = Field(default=None, ge=1, le=25000)
    paid_payload: str | None = None
    spoiler: bool = False
    invert_media: bool = False
    link_preview: bool = True
    silent: bool = False
    noforwards: bool = False
    pin: bool = False
    schedule_date: str | None = None
    buttons: list[list[dict[str, Any]]] | None = None

    @classmethod
    def encode(cls, spec: ChannelPostSpec, parts: Uploads) -> "PostPayload":
        spec.validate()
        data = {field.name: getattr(spec, field.name) for field in fields(spec)}
        paid = data.pop("paid_media")
        if spec.entities is not None and not all(isinstance(e, dict) for e in spec.entities):
            require_legithon()
            from .entities import serialize_entities

            data["entities"] = serialize_entities(spec.entities)
        data["schedule_date"] = spec.schedule_date.isoformat() if spec.schedule_date else None
        data["voice"] = parts.add(spec.voice, "voice.mp3")
        data["video_note"] = parts.add(spec.video_note, "video.mp4")
        sources = paid if paid is not None else spec.media
        if sources is not None:
            items = []
            for item in sources if isinstance(sources, list) else [sources]:
                if not isinstance(item, PaidMediaItem):
                    item = PaidMediaItem(item, media_type=spec.media_type, spoiler=spec.spoiler)
                name = item.file_name or (
                    Path(item.media).name if isinstance(item.media, (str, Path)) else "media.bin"
                )
                items.append({
                    "media": parts.add(item.media, name), "file_name": name,
                    "thumb": parts.add(item.thumb, "thumb.jpg"), "media_type": item.media_type,
                    "spoiler": item.spoiler, "width": item.width, "height": item.height,
                    "duration": item.duration,
                })
            data["media"] = items
        return cls.model_validate(data)

    def decode(self, files: Attachments) -> ChannelPostSpec:
        data = self.model_dump()
        if self.schedule_date is not None:
            data["schedule_date"] = datetime.fromisoformat(self.schedule_date)
        data["voice"] = files.take(self.voice)
        data["video_note"] = files.take(self.video_note)
        if self.media is not None:
            items = []
            for entry in self.media:
                item = entry.model_dump()
                item["media"] = files.take(entry.media)
                item["thumb"] = files.take(entry.thumb)
                items.append(PaidMediaItem(**item))
            data["media"] = items
        files.finish()
        spec = ChannelPostSpec(**data)
        spec.validate()
        return spec
