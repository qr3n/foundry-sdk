from enum import Enum


class AccountStatus(str, Enum):
    ACTIVE = "active"
    COOLDOWN = "cooldown"
    RESTRICTED = "restricted"
    FROZEN = "frozen"
    BANNED = "banned"
    UNAUTHORIZED = "unauthorized"
    DISABLED = "disabled"


class SpamStatus(str, Enum):
    UNKNOWN = "unknown"
    CLEAN = "clean"
    TEMP_SPAMBLOCK = "temp_spamblock"
    PERMANENT_SPAMBLOCK = "permanent_spamblock"
    FROZEN = "frozen"


class ProxyProtocol(str, Enum):
    SOCKS5 = "socks5"
    SOCKS4 = "socks4"
    HTTP = "http"
    MTPROTO = "mtproto"


class ProxyStatus(str, Enum):
    ACTIVE = "active"
    COOLDOWN = "cooldown"
    DEAD = "dead"
    DISABLED = "disabled"
