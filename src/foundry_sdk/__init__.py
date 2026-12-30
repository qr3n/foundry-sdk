"""Standalone client for Foundry Gateway."""

__version__ = "0.7.0"

from .client import FoundryClient as FoundryClient
from .client import RemoteAccountClient as RemoteAccountClient
from .bot import (
    BotConversation as BotConversation,
    AssertMessage as AssertMessage,
    Branch as Branch,
    Repeat as Repeat,
    Stop as Stop,
    WaitButton as WaitButton,
    BotFlow as BotFlow,
    BotMenuEdge as BotMenuEdge,
    BotMenuGraph as BotMenuGraph,
    BotMenuNode as BotMenuNode,
    ClickButton as ClickButton,
    ExplorationPolicy as ExplorationPolicy,
    SendText as SendText,
    Sleep as Sleep,
    Start as Start,
    WaitMessage as WaitMessage,
)
from .enums import AccountStatus as AccountStatus
from .enums import ProxyProtocol as ProxyProtocol
from .enums import ProxyStatus as ProxyStatus
from .enums import SpamStatus as SpamStatus
from .errors import FoundryError as FoundryError
from .errors import GatewayError as GatewayError
from .errors import MediaConversionError as MediaConversionError
from .errors import RemoteRPCError as RemoteRPCError
from .errors import (
    ConversationResyncRequired as ConversationResyncRequired,
    AmbiguousButton as AmbiguousButton,
    BotAutomationError as BotAutomationError,
    BotMessageNotFound as BotMessageNotFound,
    ButtonNotFound as ButtonNotFound,
    ConversationClosed as ConversationClosed,
    ConversationTimeout as ConversationTimeout,
)
from .models import BatchJoinConfig as BatchJoinConfig
from .models import BotButton as BotButton
from .models import BotMenuSnapshot as BotMenuSnapshot
from .models import BotMessage as BotMessage
from .models import BirthdaySpec as BirthdaySpec
from .models import ChannelPostSpec as ChannelPostSpec
from .models import FoundryEvent as FoundryEvent
from .models import JoinConfig as JoinConfig
from .models import MusicSpec as MusicSpec
from .models import PaidMediaItem as PaidMediaItem
from .models import PersonalChannelSpec as PersonalChannelSpec
from .models import ProfileSpec as ProfileSpec

from .resources import Account, AccountSummary, AccountHealth, Batch, Project, Proxy, Job, FlowRun, OperationReceipt, Message, ImportItem, ImportReport, Page, BatchResult

from .errors import AuthenticationError, InvalidRequest, AccountBusy, Conflict, NotFound, OutcomeUnknown, FloodWait

from .bot import Capture,SetVar,Pause,Return,WaitEdit,WaitMedia,WaitAny,IfButton,Switch,RepeatUntil

from .handles import BotClient,FlowEvent,FlowHandle,ExplorationHandle,FlowResult,FlowOutput

__all__ = [
    "BotClient",
    "FlowEvent",
    "FlowHandle",
    "ExplorationHandle",
    "FlowResult",
    "FlowOutput",

    "Capture",
    "SetVar",
    "Pause",
    "Return",
    "WaitEdit",
    "WaitMedia",
    "WaitAny",
    "IfButton",
    "Switch",
    "RepeatUntil",

    "AuthenticationError",
    "InvalidRequest",
    "AccountBusy",
    "Conflict",
    "NotFound",
    "OutcomeUnknown",
    "FloodWait",

    "Account",
    "AccountSummary",
    "AccountHealth",
    "Batch",
    "Project",
    "Proxy",
    "Job",
    "FlowRun",
    "OperationReceipt",
    "Message",
    "ImportItem",
    "ImportReport",
    "Page",
    "BatchResult",

    "__version__",
    "FoundryClient",
    "RemoteAccountClient",
    "BotConversation",
    "AssertMessage",
    "Branch",
    "Repeat",
    "Stop",
    "WaitButton",
    "BotFlow",
    "Start",
    "WaitMessage",
    "SendText",
    "ClickButton",
    "Sleep",
    "ExplorationPolicy",
    "BotMenuGraph",
    "BotMenuNode",
    "BotMenuEdge",
    "BotButton",
    "BotMessage",
    "BotMenuSnapshot",
    "BirthdaySpec",
    "PersonalChannelSpec",
    "MusicSpec",
    "ProfileSpec",
    "FoundryEvent",
    "JoinConfig",
    "BatchJoinConfig",
    "PaidMediaItem",
    "ChannelPostSpec",
    "FoundryError",
    "MediaConversionError",
    "GatewayError",
    "RemoteRPCError",
    "BotAutomationError",
    "ConversationTimeout",
    "ConversationClosed",
    "BotMessageNotFound",
    "ButtonNotFound",
    "ConversationResyncRequired",
    "AmbiguousButton",
    "AccountStatus",
    "SpamStatus",
    "ProxyProtocol",
    "ProxyStatus",
]
