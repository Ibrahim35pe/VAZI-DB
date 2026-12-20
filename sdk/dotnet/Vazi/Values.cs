// UNTESTED-NO-TOOLCHAIN: written against docs/VZP_PROTOCOL.md mirroring
// the tested Rust/TypeScript/Python SDKs; no .NET SDK exists on the
// build machine, so this has never been compiled or run.

using System.Buffers.Binary;
using System.Numerics;
using System.Text;

namespace Vazi;

/// <summary>Money: minor units (exact i128 on the wire) + currency.</summary>
public sealed record Money(BigInteger Minor, string Currency)
{
    public static Money Of(long minor, string currency) => new(minor, currency);
}

public sealed record Json(string Value);
public sealed record Email(string Value);
public sealed record Phone(string Value);

/// <summary>Hundredths of a percent: 12.5% = 1250.</summary>
public sealed record Percentage(long PercentX100);

public sealed record GeoPoint(double Lat, double Lon);

/// <summary>
/// Typed VZP/1 values. Plain C# mapping: null, bool, short, int, long,
/// ulong, double, decimal, string, byte[], Guid, DateOnly, TimeOnly,
/// DateTimeOffset (timestamp, UTC). Semantic types are the records
/// above. Decimal encodes via its exact 96-bit scaled integer; values
/// decoded from the wire whose scale/magnitude exceed System.Decimal
/// throw instead of silently rounding.
/// </summary>
public static class Values
{
    private static void PutLenBytes(List<byte> output, byte[] bytes)
    {
        Span<byte> len = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32LittleEndian(len, (uint)bytes.Length);
        output.AddRange(len.ToArray());
        output.AddRange(bytes);
    }

    private static byte[] I128Le(BigInteger value)
    {
        BigInteger limit = BigInteger.One << 127;
        if (value >= limit || value < -limit)
        {
            throw new ArgumentException($"value does not fit in i128: {value}");
        }
        BigInteger unsigned = value % (BigInteger.One << 128);
        if (unsigned < 0)
        {
            unsigned += BigInteger.One << 128;
        }
        byte[] little = unsigned.ToByteArray(isUnsigned: true, isBigEndian: false);
        byte[] result = new byte[16];
        Array.Copy(little, result, Math.Min(little.Length, 16));
        return result;
    }

    private static BigInteger I128FromLe(ReadOnlySpan<byte> bytes)
    {
        BigInteger unsigned = new(bytes, isUnsigned: true, isBigEndian: false);
        if ((bytes[15] & 0x80) != 0)
        {
            unsigned -= BigInteger.One << 128;
        }
        return unsigned;
    }

    /// <summary>Phase-0 versioned value encoding: version + tag + LE body.</summary>
    public static byte[] Encode(object? value)
    {
        var output = new List<byte> { 1 };
        Span<byte> tmp = stackalloc byte[16];
        switch (value)
        {
            case null:
                output.Add(0);
                break;
            case bool b:
                output.Add(1);
                output.Add(b ? (byte)1 : (byte)0);
                break;
            case short s:
                output.Add(2);
                BinaryPrimitives.WriteInt16LittleEndian(tmp, s);
                output.AddRange(tmp[..2].ToArray());
                break;
            case int i:
                output.Add(3);
                BinaryPrimitives.WriteInt32LittleEndian(tmp, i);
                output.AddRange(tmp[..4].ToArray());
                break;
            case long l:
                output.Add(4);
                BinaryPrimitives.WriteInt64LittleEndian(tmp, l);
                output.AddRange(tmp[..8].ToArray());
                break;
            case ulong u:
                output.Add(5);
                BinaryPrimitives.WriteUInt64LittleEndian(tmp, u);
                output.AddRange(tmp[..8].ToArray());
                break;
            case double d:
                output.Add(6);
                BinaryPrimitives.WriteDoubleLittleEndian(tmp, d);
                output.AddRange(tmp[..8].ToArray());
                break;
            case decimal dec:
            {
                output.Add(7);
                int[] bits = decimal.GetBits(dec);
                BigInteger scaled = (BigInteger)(uint)bits[0]
                    | ((BigInteger)(uint)bits[1] << 32)
                    | ((BigInteger)(uint)bits[2] << 64);
                if (bits[3] < 0)
                {
                    scaled = -scaled;
                }
                int scale = (bits[3] >> 16) & 0xff;
                output.AddRange(I128Le(scaled));
                output.Add((byte)scale);
                break;
            }
            case string s:
                output.Add(8);
                PutLenBytes(output, Encoding.UTF8.GetBytes(s));
                break;
            case byte[] bytes:
                output.Add(9);
                PutLenBytes(output, bytes);
                break;
            case Guid guid:
                output.Add(10);
                // Wire order is the canonical hex order (big-endian fields),
                // matching the other SDKs; Guid.ToByteArray is mixed-endian.
                output.AddRange(Convert.FromHexString(guid.ToString("N")));
                break;
            case Json json:
                output.Add(11);
                PutLenBytes(output, Encoding.UTF8.GetBytes(json.Value));
                break;
            case DateOnly date:
                output.Add(12);
                BinaryPrimitives.WriteInt32LittleEndian(
                    tmp, date.DayNumber - new DateOnly(1970, 1, 1).DayNumber);
                output.AddRange(tmp[..4].ToArray());
                break;
            case TimeOnly time:
                output.Add(13);
                BinaryPrimitives.WriteInt64LittleEndian(tmp, time.Ticks / 10);
                output.AddRange(tmp[..8].ToArray());
                break;
            case DateTimeOffset timestamp:
                output.Add(14);
                long micros = (timestamp.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10;
                BinaryPrimitives.WriteInt64LittleEndian(tmp, micros);
                output.AddRange(tmp[..8].ToArray());
                break;
            case Money money:
                if (money.Currency.Length != 3
                    || money.Currency != money.Currency.ToUpperInvariant())
                {
                    throw new ArgumentException($"invalid currency: {money.Currency}");
                }
                output.Add(15);
                output.AddRange(I128Le(money.Minor));
                output.AddRange(Encoding.ASCII.GetBytes(money.Currency));
                break;
            case Percentage percentage:
                output.Add(16);
                BinaryPrimitives.WriteInt64LittleEndian(tmp, percentage.PercentX100);
                output.AddRange(tmp[..8].ToArray());
                break;
            case Email email:
                output.Add(17);
                PutLenBytes(output, Encoding.UTF8.GetBytes(email.Value));
                break;
            case Phone phone:
                output.Add(18);
                PutLenBytes(output, Encoding.UTF8.GetBytes(phone.Value));
                break;
            case GeoPoint geo:
                output.Add(19);
                BinaryPrimitives.WriteDoubleLittleEndian(tmp, geo.Lat);
                output.AddRange(tmp[..8].ToArray());
                BinaryPrimitives.WriteDoubleLittleEndian(tmp, geo.Lon);
                output.AddRange(tmp[..8].ToArray());
                break;
            default:
                throw new ArgumentException(
                    $"cannot encode value of type {value.GetType().Name}");
        }
        return output.ToArray();
    }

    private ref struct Cursor
    {
        private readonly ReadOnlySpan<byte> _buf;
        private int _pos;

        public Cursor(ReadOnlySpan<byte> buf)
        {
            _buf = buf;
            _pos = 0;
        }

        public ReadOnlySpan<byte> Take(int count)
        {
            if (_pos + count > _buf.Length)
            {
                throw new ArgumentException("truncated value encoding");
            }
            ReadOnlySpan<byte> slice = _buf.Slice(_pos, count);
            _pos += count;
            return slice;
        }

        public string Text()
        {
            int length = (int)BinaryPrimitives.ReadUInt32LittleEndian(Take(4));
            return Encoding.UTF8.GetString(Take(length));
        }
    }

    public static object? Decode(ReadOnlySpan<byte> buf)
    {
        var cursor = new Cursor(buf);
        int version = cursor.Take(1)[0];
        if (version != 1)
        {
            throw new ArgumentException($"unsupported value encoding version {version}");
        }
        int tag = cursor.Take(1)[0];
        switch (tag)
        {
            case 0:
                return null;
            case 1:
                return cursor.Take(1)[0] != 0;
            case 2:
                return BinaryPrimitives.ReadInt16LittleEndian(cursor.Take(2));
            case 3:
                return BinaryPrimitives.ReadInt32LittleEndian(cursor.Take(4));
            case 4:
                return BinaryPrimitives.ReadInt64LittleEndian(cursor.Take(8));
            case 5:
                return BinaryPrimitives.ReadUInt64LittleEndian(cursor.Take(8));
            case 6:
                return BinaryPrimitives.ReadDoubleLittleEndian(cursor.Take(8));
            case 7:
            {
                BigInteger scaled = I128FromLe(cursor.Take(16));
                int scale = cursor.Take(1)[0];
                if (scale > 28 || BigInteger.Abs(scaled) >= (BigInteger.One << 96))
                {
                    throw new ArgumentException(
                        "decimal on the wire exceeds System.Decimal range/scale");
                }
                bool negative = scaled < 0;
                BigInteger magnitude = BigInteger.Abs(scaled);
                int lo = (int)(uint)(magnitude & 0xffffffff);
                int mid = (int)(uint)((magnitude >> 32) & 0xffffffff);
                int hi = (int)(uint)((magnitude >> 64) & 0xffffffff);
                return new decimal(lo, mid, hi, negative, (byte)scale);
            }
            case 8:
                return cursor.Text();
            case 9:
            {
                int length = (int)BinaryPrimitives.ReadUInt32LittleEndian(cursor.Take(4));
                return cursor.Take(length).ToArray();
            }
            case 10:
                return Guid.ParseExact(
                    Convert.ToHexString(cursor.Take(16)), "N");
            case 11:
                return new Json(cursor.Text());
            case 12:
            {
                int days = BinaryPrimitives.ReadInt32LittleEndian(cursor.Take(4));
                return DateOnly.FromDayNumber(
                    new DateOnly(1970, 1, 1).DayNumber + days);
            }
            case 13:
            {
                long micros = BinaryPrimitives.ReadInt64LittleEndian(cursor.Take(8));
                return TimeOnly.FromTimeSpan(TimeSpan.FromTicks(micros * 10));
            }
            case 14:
            {
                long micros = BinaryPrimitives.ReadInt64LittleEndian(cursor.Take(8));
                return DateTimeOffset.UnixEpoch.AddTicks(micros * 10);
            }
            case 15:
            {
                BigInteger minor = I128FromLe(cursor.Take(16));
                string currency = Encoding.ASCII.GetString(cursor.Take(3));
                return new Money(minor, currency);
            }
            case 16:
                return new Percentage(
                    BinaryPrimitives.ReadInt64LittleEndian(cursor.Take(8)));
            case 17:
                return new Email(cursor.Text());
            case 18:
                return new Phone(cursor.Text());
            case 19:
            {
                double lat = BinaryPrimitives.ReadDoubleLittleEndian(cursor.Take(8));
                double lon = BinaryPrimitives.ReadDoubleLittleEndian(cursor.Take(8));
                return new GeoPoint(lat, lon);
            }
            default:
                throw new ArgumentException($"unknown value tag {tag}");
        }
    }
}
