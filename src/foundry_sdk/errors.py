from typing import Optional


class FoundryError(Exception):
    """Base exception for all Foundry errors."""


class MediaConversionError(FoundryError):
    """Raised when ffmpeg/ffprobe media conversion or probing fails."""


class GatewayError(FoundryError):
    """Raised when the Foundry HTTP/WS Gateway or remote SDK encounters an error."""

    def __init__(
        self,
        message: str,
        *,
        code: str | int | None = None,
        request_id: str | None = None,
        status: int | None = None,
        operation_id: str | None = None,
        retryable: bool = False,
        retry_after: float | None = None,
        details: list | None = None,
    ):
        self.code = code
        self.request_id = request_id
        self.status = status
        self.operation_id = operation_id
        self.retryable = retryable
        self.retry_after = retry_after
        self.details = details or []
        super().__init__(message)


class AuthenticationError(GatewayError):
    """Missing or invalid Foundry credentials."""


class InvalidRequest(GatewayError):
    """Invalid parameters. Check details for field locations."""


class AccountBusy(GatewayError):
    """An account is busy or unavailable."""


class Conflict(GatewayError):
    """A reserved identifier has different parameters."""


class NotFound(GatewayError):
    """No matching record in this scope."""


class OutcomeUnknown(GatewayError):
    """A write could not be confirmed. Reconcile before retrying."""


class RemoteRPCError(GatewayError):
    """Fallback exception for remote Telegram RPC errors without a local class match."""

    def __init__(
        self,
        error_type: str,
        message: str,
        *,
        code: Optional[int] = None,
        seconds: Optional[int] = None,
        attributes: dict[str, object] | None = None,
    ) -> None:
        self.error_type = error_type
        self.code = code
        self.message = message
        self.seconds = seconds
        self.attributes = attributes or {}
        super().__init__(
            f"{error_type} (code={code}): {message}", code=code, retry_after=seconds
        )

    @classmethod
    def from_payload(cls, payload: dict) -> "RemoteRPCError":
        name = str(payload.get("error_type") or "RPCError")
        return cls(
            name,
            str(payload.get("raw_message") or payload.get("message") or name),
            code=payload.get("code"),
            seconds=payload.get("seconds"),
            attributes=payload.get("attributes") or {},
        )


class BotAutomationError(GatewayError):
    """Base error raised by the high-level bot conversation helpers."""


class ConversationTimeout(BotAutomationError):
    """A bot did not produce a matching message before the deadline."""


class ConversationClosed(BotAutomationError):
    """An operation was attempted after a bot conversation was closed."""


class BotMessageNotFound(BotAutomationError):
    """A requested bot message could not be found."""


class ButtonNotFound(BotAutomationError):
    """No button matched the supplied selector."""


class AmbiguousButton(BotAutomationError):
    """A button selector matched more than one button."""


class ConversationResyncRequired(BotAutomationError):
    """The missing history could not be recovered within the read budget."""


class FloodWait(RemoteRPCError):
    """An explicit Telegram rate limit. See retry_after in seconds."""
