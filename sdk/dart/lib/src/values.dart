// UNTESTED-NO-TOOLCHAIN: written against docs/VZP_PROTOCOL.md mirroring
// the tested Rust/TypeScript/Python SDKs; no Dart SDK exists on the
// build machine, so this has never been analyzed or run.

import 'dart:convert';
import 'dart:typed_data';

/// Money: minor units (exact i128 on the wire) + currency.
class Money {
  final BigInt minor;
  final String currency;

  const Money(this.minor, this.currency);

  factory Money.of(int minor, String currency) =>
      Money(BigInt.from(minor), currency);

  @override
  bool operator ==(Object other) =>
      other is Money && other.minor == minor && other.currency == currency;

  @override
  int get hashCode => Object.hash(minor, currency);

  @override
  String toString() => 'Money($minor, $currency)';
}

/// Decimal: scaled integer + scale (exact).
class DecimalValue {
  final BigInt scaled;
  final int scale;

  const DecimalValue(this.scaled, this.scale);

  factory DecimalValue.of(int scaled, int scale) =>
      DecimalValue(BigInt.from(scaled), scale);

  @override
  bool operator ==(Object other) =>
      other is DecimalValue && other.scaled == scaled && other.scale == scale;

  @override
  int get hashCode => Object.hash(scaled, scale);

  @override
  String toString() => 'DecimalValue($scaled, scale: $scale)';
}

class Uuid {
  final Uint8List bytes; // 16 bytes, canonical order

  Uuid(this.bytes) {
    if (bytes.length != 16) {
      throw ArgumentError('uuid must be 16 bytes');
    }
  }

  factory Uuid.parse(String s) {
    final hex = s.replaceAll('-', '');
    if (hex.length != 32) {
      throw ArgumentError('invalid uuid: $s');
    }
    final bytes = Uint8List(16);
    for (var i = 0; i < 16; i++) {
      bytes[i] = int.parse(hex.substring(i * 2, i * 2 + 2), radix: 16);
    }
    return Uuid(bytes);
  }

  @override
  bool operator ==(Object other) {
    if (other is! Uuid) return false;
    for (var i = 0; i < 16; i++) {
      if (other.bytes[i] != bytes[i]) return false;
    }
    return true;
  }

  @override
  int get hashCode => Object.hashAll(bytes);

  @override
  String toString() {
    final hex = bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join();
    return '${hex.substring(0, 8)}-${hex.substring(8, 12)}-'
        '${hex.substring(12, 16)}-${hex.substring(16, 20)}-'
        '${hex.substring(20, 32)}';
  }
}

class Json {
  final String value;
  const Json(this.value);

  @override
  bool operator ==(Object other) => other is Json && other.value == value;

  @override
  int get hashCode => value.hashCode;
}

class Email {
  final String value;
  const Email(this.value);

  @override
  bool operator ==(Object other) => other is Email && other.value == value;

  @override
  int get hashCode => value.hashCode;
}

class Phone {
  final String value;
  const Phone(this.value);

  @override
  bool operator ==(Object other) => other is Phone && other.value == value;

  @override
  int get hashCode => value.hashCode;
}

/// Hundredths of a percent: 12.5% = 1250.
class Percentage {
  final int percentX100;
  const Percentage(this.percentX100);

  @override
  bool operator ==(Object other) =>
      other is Percentage && other.percentX100 == percentX100;

  @override
  int get hashCode => percentX100.hashCode;
}

class GeoPoint {
  final double lat;
  final double lon;
  const GeoPoint(this.lat, this.lon);

  @override
  bool operator ==(Object other) =>
      other is GeoPoint && other.lat == lat && other.lon == lon;

  @override
  int get hashCode => Object.hash(lat, lon);
}

class Int16 {
  final int value;
  const Int16(this.value);

  @override
  bool operator ==(Object other) => other is Int16 && other.value == value;

  @override
  int get hashCode => value.hashCode;
}

class Int32 {
  final int value;
  const Int32(this.value);

  @override
  bool operator ==(Object other) => other is Int32 && other.value == value;

  @override
  int get hashCode => value.hashCode;
}

/// Unsigned 64-bit (Dart int is signed 64-bit).
class UInt64 {
  final BigInt value;
  const UInt64(this.value);

  @override
  bool operator ==(Object other) => other is UInt64 && other.value == value;

  @override
  int get hashCode => value.hashCode;
}

/// Date: days since 1970-01-01.
class VaziDate {
  final int days;
  const VaziDate(this.days);

  factory VaziDate.of(int year, int month, int day) {
    final dt = DateTime.utc(year, month, day);
    return VaziDate(dt.millisecondsSinceEpoch ~/ Duration.millisecondsPerDay);
  }

  @override
  bool operator ==(Object other) => other is VaziDate && other.days == days;

  @override
  int get hashCode => days.hashCode;
}

/// Time of day: microseconds since midnight.
class TimeOfDay {
  final int micros;
  const TimeOfDay(this.micros);

  @override
  bool operator ==(Object other) =>
      other is TimeOfDay && other.micros == micros;

  @override
  int get hashCode => micros.hashCode;
}

/// Typed VZP/1 values. Plain Dart mapping: null, bool, int (int64),
/// double, String (text), Uint8List (binary), DateTime (timestamp,
/// UTC). Semantic types are the classes above.
class Values {
  static Uint8List _lenBytes(Uint8List bytes) {
    final out = BytesBuilder();
    final len = ByteData(4)..setUint32(0, bytes.length, Endian.little);
    out.add(len.buffer.asUint8List());
    out.add(bytes);
    return out.toBytes();
  }

  static Uint8List _i128Le(BigInt value) {
    final limit = BigInt.one << 127;
    if (value >= limit || value < -limit) {
      throw ArgumentError('value does not fit in i128: $value');
    }
    var unsigned = value % (BigInt.one << 128);
    final out = Uint8List(16);
    for (var i = 0; i < 16; i++) {
      out[i] = (unsigned & BigInt.from(0xff)).toInt();
      unsigned = unsigned >> 8;
    }
    return out;
  }

  static BigInt _i128FromLe(Uint8List bytes) {
    var unsigned = BigInt.zero;
    for (var i = 15; i >= 0; i--) {
      unsigned = (unsigned << 8) | BigInt.from(bytes[i]);
    }
    if (bytes[15] & 0x80 != 0) {
      unsigned -= BigInt.one << 128;
    }
    return unsigned;
  }

  static Uint8List _intLe(int value, int count) {
    final data = ByteData(8)..setInt64(0, value, Endian.little);
    return data.buffer.asUint8List().sublist(0, count);
  }

  /// Phase-0 versioned value encoding: version byte + tag + LE body.
  static Uint8List encode(Object? value) {
    final out = BytesBuilder();
    out.addByte(1);
    if (value == null) {
      out.addByte(0);
    } else if (value is bool) {
      out.addByte(1);
      out.addByte(value ? 1 : 0);
    } else if (value is Int16) {
      out.addByte(2);
      out.add(_intLe(value.value, 2));
    } else if (value is Int32) {
      out.addByte(3);
      out.add(_intLe(value.value, 4));
    } else if (value is int) {
      out.addByte(4);
      out.add(_intLe(value, 8));
    } else if (value is UInt64) {
      out.addByte(5);
      out.add(_i128Le(value.value).sublist(0, 8));
    } else if (value is double) {
      out.addByte(6);
      final data = ByteData(8)..setFloat64(0, value, Endian.little);
      out.add(data.buffer.asUint8List());
    } else if (value is DecimalValue) {
      out.addByte(7);
      out.add(_i128Le(value.scaled));
      out.addByte(value.scale);
    } else if (value is String) {
      out.addByte(8);
      out.add(_lenBytes(Uint8List.fromList(utf8.encode(value))));
    } else if (value is Uint8List) {
      out.addByte(9);
      out.add(_lenBytes(value));
    } else if (value is Uuid) {
      out.addByte(10);
      out.add(value.bytes);
    } else if (value is Json) {
      out.addByte(11);
      out.add(_lenBytes(Uint8List.fromList(utf8.encode(value.value))));
    } else if (value is VaziDate) {
      out.addByte(12);
      out.add(_intLe(value.days, 4));
    } else if (value is TimeOfDay) {
      out.addByte(13);
      out.add(_intLe(value.micros, 8));
    } else if (value is DateTime) {
      out.addByte(14);
      out.add(_intLe(value.toUtc().microsecondsSinceEpoch, 8));
    } else if (value is Money) {
      if (value.currency.length != 3 ||
          value.currency != value.currency.toUpperCase()) {
        throw ArgumentError('invalid currency: ${value.currency}');
      }
      out.addByte(15);
      out.add(_i128Le(value.minor));
      out.add(ascii.encode(value.currency));
    } else if (value is Percentage) {
      out.addByte(16);
      out.add(_intLe(value.percentX100, 8));
    } else if (value is Email) {
      out.addByte(17);
      out.add(_lenBytes(Uint8List.fromList(utf8.encode(value.value))));
    } else if (value is Phone) {
      out.addByte(18);
      out.add(_lenBytes(Uint8List.fromList(utf8.encode(value.value))));
    } else if (value is GeoPoint) {
      out.addByte(19);
      final data = ByteData(16)
        ..setFloat64(0, value.lat, Endian.little)
        ..setFloat64(8, value.lon, Endian.little);
      out.add(data.buffer.asUint8List());
    } else {
      throw ArgumentError(
          'cannot encode value of type ${value.runtimeType}');
    }
    return out.toBytes();
  }

  static Object? decode(Uint8List buf) {
    var pos = 0;
    Uint8List take(int count) {
      if (pos + count > buf.length) {
        throw ArgumentError('truncated value encoding');
      }
      final slice = buf.sublist(pos, pos + count);
      pos += count;
      return slice;
    }

    String text() {
      final length =
          ByteData.sublistView(take(4)).getUint32(0, Endian.little);
      return utf8.decode(take(length));
    }

    int intLe(int count) {
      final bytes = Uint8List(8);
      bytes.setRange(0, count, take(count));
      // Sign-extend narrow values.
      if (count < 8 && bytes[count - 1] & 0x80 != 0) {
        for (var i = count; i < 8; i++) {
          bytes[i] = 0xff;
        }
      }
      return ByteData.sublistView(bytes).getInt64(0, Endian.little);
    }

    final version = take(1)[0];
    if (version != 1) {
      throw ArgumentError('unsupported value encoding version $version');
    }
    final tag = take(1)[0];
    switch (tag) {
      case 0:
        return null;
      case 1:
        return take(1)[0] != 0;
      case 2:
        return intLe(2);
      case 3:
        return intLe(4);
      case 4:
        return intLe(8);
      case 5:
        final bytes = Uint8List(16)..setRange(0, 8, take(8));
        return UInt64(_i128FromLe(bytes));
      case 6:
        return ByteData.sublistView(take(8)).getFloat64(0, Endian.little);
      case 7:
        final scaled = _i128FromLe(take(16));
        final scale = take(1)[0];
        return DecimalValue(scaled, scale);
      case 8:
        return text();
      case 9:
        final length =
            ByteData.sublistView(take(4)).getUint32(0, Endian.little);
        return take(length);
      case 10:
        return Uuid(take(16));
      case 11:
        return Json(text());
      case 12:
        return VaziDate(intLe(4));
      case 13:
        return TimeOfDay(intLe(8));
      case 14:
        return DateTime.fromMicrosecondsSinceEpoch(intLe(8), isUtc: true);
      case 15:
        final minor = _i128FromLe(take(16));
        final currency = ascii.decode(take(3));
        return Money(minor, currency);
      case 16:
        return Percentage(intLe(8));
      case 17:
        return Email(text());
      case 18:
        return Phone(text());
      case 19:
        final data = ByteData.sublistView(take(16));
        return GeoPoint(
          data.getFloat64(0, Endian.little),
          data.getFloat64(8, Endian.little),
        );
      default:
        throw ArgumentError('unknown value tag $tag');
    }
  }
}
