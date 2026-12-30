import os
from pathlib import Path
from typing import Union

from .errors import MediaConversionError

MediaSource = Union[Path, str, bytes, bytearray]
MAX_MEDIA_BYTES = 64 * 1024 * 1024


def checked_bytes(source: MediaSource) -> bytes:
    if isinstance(source, (bytes, bytearray)):
        raw = bytes(source)
    else:
        with Path(source).open("rb") as stream:
            size = os.fstat(stream.fileno()).st_size
            if not 0 < size <= MAX_MEDIA_BYTES:
                raise MediaConversionError("Invalid media size")
            raw = stream.read(size + 1)
    if not 0 < len(raw) <= MAX_MEDIA_BYTES:
        raise MediaConversionError("Empty or oversized media")
    return raw
