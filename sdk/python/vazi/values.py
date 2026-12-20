"""Typed values for the VAZI Python SDK.

Plain Python mapping: None, bool, int -> Int64, float -> Float64,
str -> Text, bytes -> Binary, decimal.Decimal -> Decimal,
uuid.UUID -> Uuid, datetime.date -> Date, datetime.time -> Time,
datetime.datetime -> Timestamp (UTC). Semantic types use the small
dataclasses below: Money, Percentage, GeoPoint, Email, Phone, Json,
Int16, Int32, UInt64.
"""

from __future__ import annotations

import datetime as _dt
import decimal as _decimal
import struct
import uuid as _uuid
from dataclasses import dataclass


@dataclass(frozen=True)
class Money:
    minor: int  # minor units (cents/piasters)
    currency: str  # 3 uppercase letters, e.g. "USD"

    @property
    def amount(self) -> _decimal.Decimal:
        return _decimal.Decimal(self.minor).scaleb(-2)


@dataclass(frozen=True)
class Percentage:
    percent_x100: int  # 12.5% = 1250

    @property
    def value(self) -> float:
        return self.percent_x100 / 100.0


@dataclass(frozen=True)
class GeoPoint:
    lat: float
    lon: float


@dataclass(frozen=True)
class Email:
    value: str


@dataclass(frozen=True)
class Phone:
    value: str


@dataclass(frozen=True)
class Json:
    value: str


@dataclass(frozen=True)
class Int16:
    value: int


@dataclass(frozen=True)
class Int32:
    value: int


@dataclass(frozen=True)
class UInt64:
    value: int


def _len_bytes(b: bytes) -> bytes:
    return struct.pack("<I", len(b)) + b


def _date_to_days(d: _dt.date) -> int:
    return (d - _dt.date(1970, 1, 1)).days


def encode_value(v) -> bytes:
    """Phase-0 versioned value encoding: version byte + tag + LE body."""
    out = bytearray([1])
    if v is None:
        out.append(0)
    elif isinstance(v, bool):
        out += bytes([1, 1 if v else 0])
    elif isinstance(v, Int16):
        out.append(2)
        out += struct.pack("<h", v.value)
    elif isinstance(v, Int32):
        out.append(3)
        out += struct.pack("<i", v.value)
    elif isinstance(v, UInt64):
        out.append(5)
        out += struct.pack("<Q", v.value)
    elif isinstance(v, int):
        out.append(4)
        out += struct.pack("<q", v)
    elif isinstance(v, float):
        out.append(6)
        out += struct.pack("<d", v)
    elif isinstance(v, _decimal.Decimal):
        sign, digits, exponent = v.as_tuple()
        scaled = 0
        for d in digits:
            scaled = scaled * 10 + d
        if sign:
            scaled = -scaled
        if exponent >= 0:
            scaled *= 10**exponent
            scale = 0
        else:
            scale = -exponent
        out.append(7)
        out += scaled.to_bytes(16, "little", signed=True)
        out.append(scale)
    elif isinstance(v, str):
        out.append(8)
        out += _len_bytes(v.encode("utf-8"))
    elif isinstance(v, (bytes, bytearray)):
        out.append(9)
        out += _len_bytes(bytes(v))
    elif isinstance(v, _uuid.UUID):
        out.append(10)
        out += v.bytes
    elif isinstance(v, Json):
        out.append(11)
        out += _len_bytes(v.value.encode("utf-8"))
    elif isinstance(v, _dt.datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=_dt.timezone.utc)
        micros = int(v.timestamp() * 1_000_000)
        out.append(14)
        out += struct.pack("<q", micros)
    elif isinstance(v, _dt.date):
        out.append(12)
        out += struct.pack("<i", _date_to_days(v))
    elif isinstance(v, _dt.time):
        micros = ((v.hour * 60 + v.minute) * 60 + v.second) * 1_000_000 + v.microsecond
        out.append(13)
        out += struct.pack("<q", micros)
    elif isinstance(v, Money):
        if len(v.currency) != 3 or not v.currency.isupper():
            raise ValueError(f"invalid currency: {v.currency!r}")
        out.append(15)
        out += v.minor.to_bytes(16, "little", signed=True)
        out += v.currency.encode("ascii")
    elif isinstance(v, Percentage):
        out.append(16)
        out += struct.pack("<q", v.percent_x100)
    elif isinstance(v, Email):
        out.append(17)
        out += _len_bytes(v.value.encode("utf-8"))
    elif isinstance(v, Phone):
        out.append(18)
        out += _len_bytes(v.value.encode("utf-8"))
    elif isinstance(v, GeoPoint):
        out.append(19)
        out += struct.pack("<dd", v.lat, v.lon)
    else:
        raise TypeError(f"cannot encode value of type {type(v).__name__}: {v!r}")
    return bytes(out)


def decode_value(buf: bytes):
    pos = 0

    def take(n: int) -> bytes:
        nonlocal pos
        if pos + n > len(buf):
            raise ValueError("truncated value encoding")
        s = buf[pos : pos + n]
        pos += n
        return s

    def text() -> str:
        (length,) = struct.unpack("<I", take(4))
        return take(length).decode("utf-8")

    version = take(1)[0]
    if version != 1:
        raise ValueError(f"unsupported value encoding version {version}")
    tag = take(1)[0]
    if tag == 0:
        return None
    if tag == 1:
        return take(1)[0] != 0
    if tag == 2:
        return struct.unpack("<h", take(2))[0]
    if tag == 3:
        return struct.unpack("<i", take(4))[0]
    if tag == 4:
        return struct.unpack("<q", take(8))[0]
    if tag == 5:
        return UInt64(struct.unpack("<Q", take(8))[0])
    if tag == 6:
        return struct.unpack("<d", take(8))[0]
    if tag == 7:
        scaled = int.from_bytes(take(16), "little", signed=True)
        scale = take(1)[0]
        return _decimal.Decimal(scaled).scaleb(-scale)
    if tag == 8:
        return text()
    if tag == 9:
        (length,) = struct.unpack("<I", take(4))
        return take(length)
    if tag == 10:
        return _uuid.UUID(bytes=take(16))
    if tag == 11:
        return Json(text())
    if tag == 12:
        (days,) = struct.unpack("<i", take(4))
        return _dt.date(1970, 1, 1) + _dt.timedelta(days=days)
    if tag == 13:
        (micros,) = struct.unpack("<q", take(8))
        secs, micro = divmod(micros, 1_000_000)
        return _dt.time(secs // 3600, (secs // 60) % 60, secs % 60, micro)
    if tag == 14:
        (micros,) = struct.unpack("<q", take(8))
        return _dt.datetime.fromtimestamp(micros / 1_000_000, tz=_dt.timezone.utc)
    if tag == 15:
        minor = int.from_bytes(take(16), "little", signed=True)
        currency = take(3).decode("ascii")
        return Money(minor, currency)
    if tag == 16:
        return Percentage(struct.unpack("<q", take(8))[0])
    if tag == 17:
        return Email(text())
    if tag == 18:
        return Phone(text())
    if tag == 19:
        lat, lon = struct.unpack("<dd", take(16))
        return GeoPoint(lat, lon)
    raise ValueError(f"unknown value tag {tag}")
