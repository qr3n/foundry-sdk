from typing import Any, Dict, List, Optional, Sequence, Union
from telethon import types

_ENTITY_TYPES = {
    "bold": types.MessageEntityBold,
    "italic": types.MessageEntityItalic,
    "underline": types.MessageEntityUnderline,
    "strike": types.MessageEntityStrike,
    "spoiler": types.MessageEntitySpoiler,
    "code": types.MessageEntityCode,
    "pre": types.MessageEntityPre,
    "text_url": types.MessageEntityTextUrl,
    "url": types.MessageEntityUrl,
    "email": types.MessageEntityEmail,
    "blockquote": types.MessageEntityBlockquote,
    "custom_emoji": types.MessageEntityCustomEmoji,
    "mention_name": types.MessageEntityMentionName,
}
_ENTITY_ALIASES = {cls.__name__.lower(): name for name, cls in _ENTITY_TYPES.items()}
_ENTITY_ALIASES["strikethrough"] = "strike"


def coerce_entities(
    entities: Optional[Sequence[Union[types.TypeMessageEntity, Dict[str, Any]]]],
) -> List[types.TypeMessageEntity]:
    """Accept both wire class names and shorthand names from local callers."""
    out: List[types.TypeMessageEntity] = []
    for item in entities or ():
        if isinstance(item, dict):
            name = str(item.get("type", "")).lower()
            name = _ENTITY_ALIASES.get(name, name)
            cls = _ENTITY_TYPES.get(name)
            if cls is None:
                raise ValueError("Unsupported entity type")
            args = dict(item)
            args.pop("type")
            if name == "pre":
                args.setdefault("language", "")
            if name == "blockquote" and type(args.get("collapsed", False)) is not bool:
                raise ValueError("Expected boolean collapsed")
            if name == "text_url" and not isinstance(args.get("url"), str):
                raise ValueError("Expected entity URL")
            for key in ("user_id", "document_id"):
                if key in args and type(args[key]) is not int:
                    raise ValueError("Expected numeric entity ID")
            try:
                item = cls(**args)
            except TypeError as exc:
                raise ValueError("Missing or invalid entity fields") from exc
        if type(item) not in _ENTITY_TYPES.values():
            raise ValueError("Unsupported entity type")
        if type(item.offset) is not int or type(item.length) is not int or item.offset < 0 or item.length < 1:
            raise ValueError("Invalid entity range")
        out.append(item)
    return out


def serialize_entities(entities: Optional[Sequence[Any]]) -> List[Dict[str, Any]]:
    """Serialize Telethon ``MessageEntity`` objects into JSON dicts."""
    if not entities:
        return []
    out: List[Dict[str, Any]] = []
    for e in coerce_entities(entities):
        entry: Dict[str, Any] = {
            "type": type(e).__name__,
            "offset": int(getattr(e, "offset", 0)),
            "length": int(getattr(e, "length", 0)),
        }
        if hasattr(e, "url") and e.url is not None:
            entry["url"] = e.url
        if hasattr(e, "language") and e.language is not None:
            entry["language"] = e.language
        if hasattr(e, "collapsed") and e.collapsed is not None:
            entry["collapsed"] = bool(e.collapsed)
        if (value:=getattr(e,"document_id",None)) is not None:
            entry["document_id"] = int(value)
        if (value:=getattr(e,"user_id",None)) is not None:
            entry["user_id"] = int(value)
        out.append(entry)
    return out
