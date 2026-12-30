"""Binary TLRequest / TLObject & RPCError codec for Gateway <-> Remote SDK."""

import inspect
import struct
from typing import Any, Dict

from telethon import errors
from telethon.extensions import BinaryReader
from telethon.tl.tlobject import TLObject, TLRequest

from .errors import GatewayError, RemoteRPCError

_VECTOR_CONSTRUCTOR = b"\x15\xc4\xb5\x1c"
_BOOL_TRUE = b"\xb5ur\x99"    # 0x997275b5
_BOOL_FALSE = b"\x37\x97\x79\xbc"  # 0xbc799737


def encode_tl_request(request: TLRequest) -> bytes:
    """Serialize any resolved Telethon/Legithon ``TLRequest`` to MTProto bytes."""
    if not isinstance(request, TLRequest):
        raise GatewayError(f"Expected TLRequest, got {type(request).__name__}")
    _list_element_format(request)
    return bytes(request)


def decode_tl_request(raw: bytes) -> TLRequest:
    """Deserialize MTProto request bytes back into a ``TLRequest`` object."""
    try:
        with BinaryReader(raw) as reader:
            obj = reader.tgread_object()
    except Exception as exc:
        raise GatewayError(f"Failed to decode TLRequest: {exc}") from exc
    if not isinstance(obj, TLRequest):
        raise GatewayError(f"Decoded TL payload is not a TLRequest: {type(obj).__name__}")
    _list_element_format(obj)
    return obj


# Primitive vectors in the installed Legithon TL schema. Other vectors
# use self-describing constructors, including Bool and TLObject.
_PRIMITIVES = {
    0xb59cf977:"int",  # phone.checkGroupCall
    0x87cf7f2f:"long", # photos.deletePhotos
    0xae59db5f:"int",  # stories.deleteStories
    0x7adc669d:"int",  # contacts.getContactIDs
    0xa556dac8:"int",  # stories.readStories
    0x55a5bb66:"long", # messages.receivedQueue
    0x9a75a1ef:"int",  # stories.togglePinned
}


def _list_element_format(request:TLRequest)->str:
    if request.CONSTRUCTOR_ID in _PRIMITIVES:
        return _PRIMITIVES[request.CONSTRUCTOR_ID]
    if "read_result" in type(request).__dict__:
        raise GatewayError("Unsupported custom TL result reader")
    return "object"


def encode_tl_result(request: TLRequest, result: Any) -> bytes:
    """Encode the response of ``client(request)`` back into wire bytes readable by ``request.read_result``."""
    if isinstance(result, bool):
        return _BOOL_TRUE if result else _BOOL_FALSE
    if isinstance(result, TLObject):
        return bytes(result)
    if isinstance(result, (list, tuple)):
        kind = _list_element_format(request)
        header = _VECTOR_CONSTRUCTOR + struct.pack("<i", len(result))
        if kind == "long":
            return header + b"".join(struct.pack("<q", int(x)) for x in result)
        if kind == "int":
            return header + b"".join(struct.pack("<i", int(x)) for x in result)
        parts = []
        for item in result:
            if isinstance(item, bool):
                parts.append(_BOOL_TRUE if item else _BOOL_FALSE)
            elif isinstance(item, TLObject):
                parts.append(bytes(item))
            else:
                raise GatewayError(f"Unsupported Vector element type: {type(item).__name__}")
        return header + b"".join(parts)
    raise GatewayError(f"Unsupported TL result type for {type(request).__name__}: {type(result).__name__}")


def decode_tl_result(request: TLRequest, raw: bytes) -> Any:
    """Decode Gateway response bytes using ``request.read_result``."""
    with BinaryReader(raw) as reader:
        return request.read_result(reader)


_CAPTURES={
    **dict.fromkeys(("TwoFaConfirmWaitError","FloodTestPhoneWaitError","FloodWaitError","FloodPremiumWaitError",
        "PasswordTooFreshError","SessionTooFreshError","SlowModeWaitError","TakeoutInitDelayError"),"seconds"),
    **dict.fromkeys(("FileMigrateError","NetworkMigrateError","PhoneMigrateError","UserMigrateError"),"new_dc"),
    **dict.fromkeys(("InterdcCallErrorError","InterdcCallRichErrorError","StatsMigrateError"),"dc"),
    "EmailUnconfirmedError":"code_length","FilePartMissingError":"which",
    "PreviousChatImportActiveWaitMinError":"minutes",
}


def serialize_rpc_error(exc: BaseException) -> Dict[str, Any]:
    name=type(exc).__name__
    attribute=_CAPTURES.get(name)
    fields={attribute:getattr(exc,attribute)} if attribute and hasattr(exc,attribute) else {}
    return {"version":2,"error_type":name,"code":getattr(exc,"code",None),
            "message":getattr(exc,"message",name),"seconds":fields.get("seconds"),"attributes":fields}


def deserialize_rpc_error(payload: Dict[str, Any]) -> Exception:
    err_type=str(payload.get("error_type") or "RPCError")
    msg=str(payload.get("raw_message") or payload.get("message") or err_type)
    code=payload.get("code")
    attrs=payload.get("attributes") or {}
    seconds=payload.get("seconds")
    cls=getattr(errors,err_type,None)
    if isinstance(cls,type) and issubclass(cls,errors.RPCError) and payload.get("version",1) in (1,2):
        try:
            params=inspect.signature(cls.__init__).parameters
            if "capture" in params:
                key=_CAPTURES.get(err_type)
                if key:
                    capture=attrs.get(key,seconds if key=="seconds" else None)
                    if type(capture) is int:
                        return cls(request=None,capture=capture)
            elif "message" in params and "code" in params:
                return cls(request=None,message=msg,code=code)
            elif "request" in params and len(params)==2:
                return cls(request=None)
        except (TypeError,ValueError,AttributeError):
            pass
    return RemoteRPCError.from_payload(payload)
