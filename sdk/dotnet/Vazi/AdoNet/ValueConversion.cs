// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Data;
using System.Globalization;
using System.Numerics;

namespace Vazi.AdoNet;

/// <summary>
/// Conversions between ADO.NET parameter/reader values and the typed
/// values the VaziClient wire codec (Vazi.Values) understands.
/// Mapping is documented in ../../README.md.
/// </summary>
internal static class ValueConversion
{
    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    internal static bool IsNumeric(object value)
    {
        return value is byte or sbyte or short or ushort or int or uint
            or long or ulong or float or double or decimal;
    }

    internal static DbType InferDbType(object? value)
    {
        return value switch
        {
            null => DbType.Object,
            DBNull => DbType.Object,
            bool => DbType.Boolean,
            byte => DbType.Byte,
            sbyte => DbType.SByte,
            short => DbType.Int16,
            ushort => DbType.UInt16,
            int => DbType.Int32,
            uint => DbType.UInt32,
            long => DbType.Int64,
            ulong => DbType.UInt64,
            float => DbType.Single,
            double => DbType.Double,
            decimal => DbType.Decimal,
            string => DbType.String,
            char => DbType.String,
            byte[] => DbType.Binary,
            Guid => DbType.Guid,
            DateOnly => DbType.Date,
            TimeOnly => DbType.Time,
            DateTime => DbType.DateTime2,
            DateTimeOffset => DbType.DateTimeOffset,
            TimeSpan => DbType.Time,
            Money => DbType.Currency,
            Percentage => DbType.Decimal,
            Json => DbType.String,
            Email => DbType.String,
            Phone => DbType.String,
            BigInteger => DbType.Decimal,
            _ => DbType.Object,
        };
    }

    internal static DbType DbTypeForType(Type type)
    {
        if (type == typeof(bool)) return DbType.Boolean;
        if (type == typeof(byte)) return DbType.Byte;
        if (type == typeof(sbyte)) return DbType.SByte;
        if (type == typeof(short)) return DbType.Int16;
        if (type == typeof(ushort)) return DbType.UInt16;
        if (type == typeof(int)) return DbType.Int32;
        if (type == typeof(uint)) return DbType.UInt32;
        if (type == typeof(long)) return DbType.Int64;
        if (type == typeof(ulong)) return DbType.UInt64;
        if (type == typeof(float)) return DbType.Single;
        if (type == typeof(double)) return DbType.Double;
        if (type == typeof(decimal)) return DbType.Decimal;
        if (type == typeof(string)) return DbType.String;
        if (type == typeof(byte[])) return DbType.Binary;
        if (type == typeof(Guid)) return DbType.Guid;
        if (type == typeof(DateOnly)) return DbType.Date;
        if (type == typeof(TimeOnly)) return DbType.Time;
        if (type == typeof(DateTime)) return DbType.DateTime2;
        if (type == typeof(DateTimeOffset)) return DbType.DateTimeOffset;
        if (type == typeof(Money)) return DbType.Currency;
        if (type == typeof(Percentage)) return DbType.Decimal;
        if (type == typeof(Json) || type == typeof(Email)
            || type == typeof(Phone))
        {
            return DbType.String;
        }
        return DbType.Object;
    }

    // ---- parameter value -> wire value --------------------------------

    internal static object? ToWire(object? value, DbType dbType)
    {
        if (value is null or DBNull)
        {
            return null;
        }
        if (value is string text)
        {
            return TryParseString(text, dbType, out object? parsed)
                ? parsed
                : text;
        }
        if (dbType is DbType.String or DbType.AnsiString
                or DbType.StringFixedLength or DbType.AnsiStringFixedLength
            && value is not (Money or Json or Email or Phone
                or Percentage or GeoPoint or byte[]))
        {
            return value switch
            {
                Guid guid => guid.ToString("D"),
                DateOnly date => date.ToString("yyyy-MM-dd", Inv),
                TimeOnly time => time.ToString("o", Inv),
                DateTime dt => dt.ToString("o", Inv),
                DateTimeOffset dto => dto.ToString("o", Inv),
                _ => Convert.ToString(value, Inv),
            };
        }
        if (TryCoerceNumeric(value, dbType, out object? coerced))
        {
            value = coerced!;
        }
        switch (value)
        {
            case bool:
            case short:
            case int:
            case long:
            case ulong:
            case double:
            case decimal:
            case string:
            case byte[]:
            case Guid:
            case DateOnly:
            case TimeOnly:
            case DateTimeOffset:
            case Money:
            case Json:
            case Email:
            case Phone:
            case Percentage:
            case GeoPoint:
                return value;
            case byte b:
                return (short)b;
            case sbyte sb:
                return (short)sb;
            case ushort us:
                return (int)us;
            case uint ui:
                return (ulong)ui;
            case float f:
                return (double)f;
            case char c:
                return c.ToString();
            case DateTime dt:
                return ToUtcOffset(dt);
            case TimeSpan ts:
                if (ts < TimeSpan.Zero || ts >= TimeSpan.FromDays(1))
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(value), ts,
                        "TimeSpan parameter must be within one day to map "
                        + "to a Vazi TIME value.");
                }
                return TimeOnly.FromTimeSpan(ts);
            case BigInteger big:
                return BigIntegerToWire(big);
            case Int128 i128:
                return BigIntegerToWire((BigInteger)i128);
            case UInt128 u128:
                return BigIntegerToWire((BigInteger)u128);
            case Enum e:
                try
                {
                    return Convert.ToInt64(e, Inv);
                }
                catch (OverflowException)
                {
                    return Convert.ToUInt64(e, Inv);
                }
            default:
                throw new ArgumentException(
                    $"Unsupported parameter value type {value.GetType().Name}. "
                    + "Supported: bool, byte, sbyte, short, ushort, int, uint, "
                    + "long, ulong, float, double, decimal, string, byte[], "
                    + "Guid, DateOnly, TimeOnly, DateTime, DateTimeOffset, "
                    + "TimeSpan (within a day), char, BigInteger, enum, and "
                    + "the Vazi semantic types Money/Json/Email/Phone/"
                    + "Percentage/GeoPoint.");
        }
    }

    private static object BigIntegerToWire(BigInteger big)
    {
        if (big >= long.MinValue && big <= long.MaxValue)
        {
            return (long)big;
        }
        if (big >= 0 && big <= ulong.MaxValue)
        {
            return (ulong)big;
        }
        // Beyond UInt64: exact decimal while it fits System.Decimal's
        // 96-bit integer range; beyond that, fail loudly rather than
        // silently rounding. Send Money or a string for bigger values.
        if (BigInteger.Abs(big) < (BigInteger.One << 96))
        {
            return (decimal)big;
        }
        throw new OverflowException(
            $"Integer value {big} exceeds Int64/UInt64 and exact Decimal "
            + "range; send it as Money or as a string instead.");
    }

    internal static DateTimeOffset ToUtcOffset(DateTime dt)
    {
        // Unspecified is treated as UTC (documented); Local is converted.
        return dt.Kind switch
        {
            DateTimeKind.Utc => new DateTimeOffset(dt, TimeSpan.Zero),
            DateTimeKind.Local => new DateTimeOffset(
                dt.ToUniversalTime(), TimeSpan.Zero),
            _ => new DateTimeOffset(
                DateTime.SpecifyKind(dt, DateTimeKind.Utc), TimeSpan.Zero),
        };
    }

    private static bool TryParseString(
        string text, DbType dbType, out object? result)
    {
        result = null;
        try
        {
            switch (dbType)
            {
                case DbType.Guid:
                    result = Guid.Parse(text);
                    return true;
                case DbType.Date:
                    result = DateOnly.Parse(text, Inv);
                    return true;
                case DbType.DateTime:
                case DbType.DateTime2:
                    result = ToUtcOffset(DateTime.Parse(
                        text, Inv,
                        DateTimeStyles.AssumeUniversal
                            | DateTimeStyles.AdjustToUniversal));
                    return true;
                case DbType.DateTimeOffset:
                    result = DateTimeOffset.Parse(
                        text, Inv, DateTimeStyles.AssumeUniversal)
                        .ToUniversalTime();
                    return true;
                case DbType.Time:
                    result = TimeOnly.Parse(text, Inv);
                    return true;
                case DbType.Decimal:
                case DbType.Currency:
                case DbType.VarNumeric:
                    result = decimal.Parse(text, NumberStyles.Number, Inv);
                    return true;
                case DbType.Boolean:
                    result = ParseBool(text);
                    return true;
                case DbType.Byte:
                    result = (short)byte.Parse(
                        text, NumberStyles.Integer, Inv);
                    return true;
                case DbType.SByte:
                    result = (short)sbyte.Parse(
                        text, NumberStyles.Integer, Inv);
                    return true;
                case DbType.Int16:
                    result = short.Parse(text, NumberStyles.Integer, Inv);
                    return true;
                case DbType.UInt16:
                    result = (int)ushort.Parse(
                        text, NumberStyles.Integer, Inv);
                    return true;
                case DbType.Int32:
                    result = int.Parse(text, NumberStyles.Integer, Inv);
                    return true;
                case DbType.UInt32:
                    result = (ulong)uint.Parse(
                        text, NumberStyles.Integer, Inv);
                    return true;
                case DbType.Int64:
                    result = long.Parse(text, NumberStyles.Integer, Inv);
                    return true;
                case DbType.UInt64:
                    result = ulong.Parse(text, NumberStyles.Integer, Inv);
                    return true;
                case DbType.Single:
                    result = (double)float.Parse(
                        text, NumberStyles.Float | NumberStyles.AllowThousands,
                        Inv);
                    return true;
                case DbType.Double:
                    result = double.Parse(
                        text, NumberStyles.Float | NumberStyles.AllowThousands,
                        Inv);
                    return true;
                case DbType.Binary:
                    // Documented: string + DbType.Binary means base64.
                    result = Convert.FromBase64String(text);
                    return true;
                default:
                    return false;
            }
        }
        catch (Exception e) when (e is FormatException or OverflowException)
        {
            throw new FormatException(
                $"Parameter value '{text}' cannot be parsed as {dbType}.", e);
        }
    }

    private static bool TryCoerceNumeric(
        object value, DbType dbType, out object? result)
    {
        result = null;
        if (!IsNumeric(value))
        {
            return false;
        }
        // Explicit DbType wins: convert with System.Convert semantics
        // (rounding/overflow throw). Inferred DbType matches the value
        // type already, so this is a no-op in the common case.
        result = dbType switch
        {
            DbType.Byte => Convert.ToByte(value, Inv),
            DbType.SByte => Convert.ToSByte(value, Inv),
            DbType.Int16 => Convert.ToInt16(value, Inv),
            DbType.UInt16 => Convert.ToUInt16(value, Inv),
            DbType.Int32 => Convert.ToInt32(value, Inv),
            DbType.UInt32 => Convert.ToUInt32(value, Inv),
            DbType.Int64 => Convert.ToInt64(value, Inv),
            DbType.UInt64 => Convert.ToUInt64(value, Inv),
            DbType.Single => Convert.ToSingle(value, Inv),
            DbType.Double => Convert.ToDouble(value, Inv),
            DbType.Decimal or DbType.Currency or DbType.VarNumeric
                => Convert.ToDecimal(value, Inv),
            DbType.Boolean => Convert.ToBoolean(value, Inv),
            _ => null,
        };
        return result is not null;
    }

    internal static bool ParseBool(string text)
    {
        string trimmed = text.Trim();
        if (bool.TryParse(trimmed, out bool parsed))
        {
            return parsed;
        }
        return trimmed switch
        {
            "1" => true,
            "0" => false,
            _ => throw new FormatException(
                $"Value '{text}' cannot be parsed as Boolean."),
        };
    }

    // ---- wire value -> typed reader getter ----------------------------

    private static InvalidCastException CannotConvert(
        object value, string target, string? guidance = null)
    {
        return new InvalidCastException(
            $"Cannot convert {value.GetType().Name} value to {target}."
            + (guidance is null ? "" : $" {guidance}"));
    }

    internal static bool AsBoolean(object value)
    {
        if (value is bool b)
        {
            return b;
        }
        if (value is string s)
        {
            return ParseBool(s);
        }
        if (IsNumeric(value))
        {
            return Convert.ToBoolean(value, Inv);
        }
        throw CannotConvert(value, "Boolean");
    }

    internal static byte AsByte(object value)
    {
        if (value is bool b)
        {
            return b ? (byte)1 : (byte)0;
        }
        if (value is string s)
        {
            return byte.Parse(s, NumberStyles.Integer, Inv);
        }
        if (IsNumeric(value))
        {
            return Convert.ToByte(value, Inv);
        }
        throw CannotConvert(value, "Byte");
    }

    internal static short AsInt16(object value)
    {
        if (value is bool b)
        {
            return b ? (short)1 : (short)0;
        }
        if (value is string s)
        {
            return short.Parse(s, NumberStyles.Integer, Inv);
        }
        if (IsNumeric(value))
        {
            return Convert.ToInt16(value, Inv);
        }
        throw CannotConvert(value, "Int16");
    }

    internal static int AsInt32(object value)
    {
        if (value is bool b)
        {
            return b ? 1 : 0;
        }
        if (value is string s)
        {
            return int.Parse(s, NumberStyles.Integer, Inv);
        }
        if (IsNumeric(value))
        {
            return Convert.ToInt32(value, Inv);
        }
        throw CannotConvert(value, "Int32");
    }

    internal static long AsInt64(object value)
    {
        if (value is bool b)
        {
            return b ? 1L : 0L;
        }
        if (value is string s)
        {
            return long.Parse(s, NumberStyles.Integer, Inv);
        }
        if (IsNumeric(value))
        {
            // OverflowException for UInt64 values above Int64.MaxValue:
            // use GetValue (UInt64) or GetDecimal instead. Honest, loud.
            return Convert.ToInt64(value, Inv);
        }
        throw CannotConvert(value, "Int64");
    }

    internal static float AsSingle(object value)
    {
        if (value is Percentage p)
        {
            return p.PercentX100 / 100f;
        }
        if (value is string s)
        {
            return float.Parse(
                s, NumberStyles.Float | NumberStyles.AllowThousands, Inv);
        }
        if (IsNumeric(value) || value is bool)
        {
            return Convert.ToSingle(value, Inv);
        }
        throw CannotConvert(value, "Single", MoneyGuidance(value));
    }

    internal static double AsDouble(object value)
    {
        if (value is Percentage p)
        {
            return p.PercentX100 / 100.0;
        }
        if (value is string s)
        {
            return double.Parse(
                s, NumberStyles.Float | NumberStyles.AllowThousands, Inv);
        }
        if (IsNumeric(value) || value is bool)
        {
            return Convert.ToDouble(value, Inv);
        }
        throw CannotConvert(value, "Double", MoneyGuidance(value));
    }

    internal static decimal AsDecimal(object value)
    {
        if (value is Percentage p)
        {
            return p.PercentX100 / 100m;
        }
        if (value is string s)
        {
            return decimal.Parse(s, NumberStyles.Number, Inv);
        }
        if (IsNumeric(value) || value is bool)
        {
            // Exact for integers incl. UInt64; double converts with
            // System.Convert rounding (documented).
            return Convert.ToDecimal(value, Inv);
        }
        throw CannotConvert(value, "Decimal", MoneyGuidance(value));
    }

    private static string? MoneyGuidance(object value)
    {
        return value is Money
            ? "Money has minor units + currency with no fixed scale; "
                + "use GetValue() to get the Vazi.Money value."
            : null;
    }

    internal static string AsString(object value)
    {
        switch (value)
        {
            case string s:
                return s;
            case Json json:
                return json.Value;
            case Email email:
                return email.Value;
            case Phone phone:
                return phone.Value;
            case Guid guid:
                return guid.ToString("D");
            case DateOnly date:
                return date.ToString("yyyy-MM-dd", Inv);
            case TimeOnly time:
                return time.ToString("o", Inv);
            case DateTimeOffset dto:
                return dto.ToString("o", Inv);
            case Percentage p:
                return (p.PercentX100 / 100m).ToString(Inv);
            case bool:
                return Convert.ToString(value, Inv)!;
            default:
                if (IsNumeric(value))
                {
                    return Convert.ToString(value, Inv)!;
                }
                throw CannotConvert(
                    value, "String",
                    MoneyGuidance(value)
                        ?? "Use GetValue() for the typed Vazi value.");
        }
    }

    internal static DateTime AsDateTime(object value)
    {
        switch (value)
        {
            case DateTimeOffset dto:
                return dto.UtcDateTime;
            case DateOnly date:
                return date.ToDateTime(TimeOnly.MinValue, DateTimeKind.Utc);
            case string s:
                return DateTime.Parse(
                    s, Inv,
                    DateTimeStyles.AssumeUniversal
                        | DateTimeStyles.AdjustToUniversal);
            default:
                throw CannotConvert(value, "DateTime");
        }
    }

    internal static Guid AsGuid(object value)
    {
        switch (value)
        {
            case Guid guid:
                return guid;
            case string s:
                return Guid.Parse(s);
            case byte[] { Length: 16 } bytes:
                // System.Guid byte order (mixed-endian), as documented.
                return new Guid(bytes);
            default:
                throw CannotConvert(value, "Guid");
        }
    }
}
