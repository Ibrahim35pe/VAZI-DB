package io.vazi;

// UNTESTED-NO-TOOLCHAIN: written against docs/VZP_PROTOCOL.md mirroring
// the tested Rust/TypeScript/Python SDKs; no Java toolchain exists on
// the build machine, so this has never been compiled or run.

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.UUID;

/**
 * Typed VZP/1 values. Plain Java mapping: null, Boolean, Short,
 * Integer, Long, BigInteger (uint64), Double, BigDecimal, String,
 * byte[], UUID, LocalDate, LocalTime, Instant. Semantic types are the
 * records below: Money, Json, Email, Phone, Percentage, GeoPoint.
 */
public final class Values {
    private Values() {}

    public record Money(BigInteger minor, String currency) {
        public static Money of(long minor, String currency) {
            return new Money(BigInteger.valueOf(minor), currency);
        }
    }

    public record Json(String value) {}
    public record Email(String value) {}
    public record Phone(String value) {}
    /** Hundredths of a percent: 12.5% = 1250. */
    public record Percentage(long percentX100) {}
    public record GeoPoint(double lat, double lon) {}
    /** Unsigned 64-bit wrapper (also decoded as this). */
    public record UInt64(BigInteger value) {}

    private static void putLenBytes(ByteArrayOutputStream out, byte[] b) {
        out.writeBytes(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(b.length).array());
        out.writeBytes(b);
    }

    private static byte[] i128le(BigInteger v) {
        BigInteger limit = BigInteger.ONE.shiftLeft(127);
        if (v.compareTo(limit) >= 0 || v.compareTo(limit.negate()) < 0) {
            throw new IllegalArgumentException("value does not fit in i128: " + v);
        }
        BigInteger u = v.mod(BigInteger.ONE.shiftLeft(128));
        byte[] be = u.toByteArray();
        byte[] le = new byte[16];
        for (int i = 0; i < Math.min(be.length, 16); i++) {
            le[i] = be[be.length - 1 - i];
        }
        return le;
    }

    private static BigInteger i128FromLe(byte[] b, int off) {
        byte[] be = new byte[16];
        for (int i = 0; i < 16; i++) {
            be[i] = b[off + 15 - i];
        }
        BigInteger u = new BigInteger(1, be);
        if ((b[off + 15] & 0x80) != 0) {
            u = u.subtract(BigInteger.ONE.shiftLeft(128));
        }
        return u;
    }

    /** Phase-0 versioned value encoding: version byte + tag + LE body. */
    public static byte[] encode(Object v) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(1);
        if (v == null) {
            out.write(0);
        } else if (v instanceof Boolean b) {
            out.write(1);
            out.write(b ? 1 : 0);
        } else if (v instanceof Short s) {
            out.write(2);
            out.writeBytes(ByteBuffer.allocate(2).order(ByteOrder.LITTLE_ENDIAN).putShort(s).array());
        } else if (v instanceof Integer i) {
            out.write(3);
            out.writeBytes(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(i).array());
        } else if (v instanceof Long l) {
            out.write(4);
            out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(l).array());
        } else if (v instanceof UInt64 u) {
            out.write(5);
            out.writeBytes(i128le(u.value()).length == 16
                    ? java.util.Arrays.copyOf(i128le(u.value()), 8) : new byte[8]);
        } else if (v instanceof Double d) {
            out.write(6);
            out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(d).array());
        } else if (v instanceof BigDecimal d) {
            out.write(7);
            BigInteger scaled = d.unscaledValue();
            int scale = d.scale();
            if (scale < 0) {
                scaled = scaled.multiply(BigInteger.TEN.pow(-scale));
                scale = 0;
            }
            out.writeBytes(i128le(scaled));
            out.write(scale);
        } else if (v instanceof String s) {
            out.write(8);
            putLenBytes(out, s.getBytes(StandardCharsets.UTF_8));
        } else if (v instanceof byte[] b) {
            out.write(9);
            putLenBytes(out, b);
        } else if (v instanceof UUID u) {
            out.write(10);
            ByteBuffer bb = ByteBuffer.allocate(16);
            bb.putLong(u.getMostSignificantBits());
            bb.putLong(u.getLeastSignificantBits());
            out.writeBytes(bb.array());
        } else if (v instanceof Json j) {
            out.write(11);
            putLenBytes(out, j.value().getBytes(StandardCharsets.UTF_8));
        } else if (v instanceof LocalDate d) {
            out.write(12);
            out.writeBytes(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt((int) d.toEpochDay()).array());
        } else if (v instanceof LocalTime t) {
            out.write(13);
            long micros = t.toNanoOfDay() / 1000;
            out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(micros).array());
        } else if (v instanceof Instant t) {
            out.write(14);
            long micros = t.getEpochSecond() * 1_000_000L + t.getNano() / 1000;
            out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(micros).array());
        } else if (v instanceof Money m) {
            if (m.currency() == null || m.currency().length() != 3
                    || !m.currency().equals(m.currency().toUpperCase())) {
                throw new IllegalArgumentException("invalid currency: " + m.currency());
            }
            out.write(15);
            out.writeBytes(i128le(m.minor()));
            out.writeBytes(m.currency().getBytes(StandardCharsets.US_ASCII));
        } else if (v instanceof Percentage p) {
            out.write(16);
            out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                    .putLong(p.percentX100()).array());
        } else if (v instanceof Email e) {
            out.write(17);
            putLenBytes(out, e.value().getBytes(StandardCharsets.UTF_8));
        } else if (v instanceof Phone p) {
            out.write(18);
            putLenBytes(out, p.value().getBytes(StandardCharsets.UTF_8));
        } else if (v instanceof GeoPoint g) {
            out.write(19);
            out.writeBytes(ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
                    .putDouble(g.lat()).putDouble(g.lon()).array());
        } else {
            throw new IllegalArgumentException("cannot encode value of type " + v.getClass().getName());
        }
        return out.toByteArray();
    }

    private static final class Cursor {
        final byte[] buf;
        int pos;

        Cursor(byte[] buf) {
            this.buf = buf;
        }

        byte[] take(int n) {
            if (pos + n > buf.length) {
                throw new IllegalArgumentException("truncated value encoding");
            }
            byte[] s = java.util.Arrays.copyOfRange(buf, pos, pos + n);
            pos += n;
            return s;
        }

        String text() {
            int len = ByteBuffer.wrap(take(4)).order(ByteOrder.LITTLE_ENDIAN).getInt();
            return new String(take(len), StandardCharsets.UTF_8);
        }
    }

    public static Object decode(byte[] buf) {
        Cursor c = new Cursor(buf);
        int version = c.take(1)[0];
        if (version != 1) {
            throw new IllegalArgumentException("unsupported value encoding version " + version);
        }
        int tag = c.take(1)[0];
        switch (tag) {
            case 0:
                return null;
            case 1:
                return c.take(1)[0] != 0;
            case 2:
                return ByteBuffer.wrap(c.take(2)).order(ByteOrder.LITTLE_ENDIAN).getShort();
            case 3:
                return ByteBuffer.wrap(c.take(4)).order(ByteOrder.LITTLE_ENDIAN).getInt();
            case 4:
                return ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).getLong();
            case 5: {
                byte[] b = c.take(8);
                byte[] be = new byte[8];
                for (int i = 0; i < 8; i++) {
                    be[i] = b[7 - i];
                }
                return new UInt64(new BigInteger(1, be));
            }
            case 6:
                return ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).getDouble();
            case 7: {
                BigInteger scaled = i128FromLe(c.take(16), 0);
                int scale = c.take(1)[0] & 0xff;
                return new BigDecimal(scaled, scale);
            }
            case 8:
                return c.text();
            case 9: {
                int len = ByteBuffer.wrap(c.take(4)).order(ByteOrder.LITTLE_ENDIAN).getInt();
                return c.take(len);
            }
            case 10: {
                ByteBuffer bb = ByteBuffer.wrap(c.take(16));
                return new UUID(bb.getLong(), bb.getLong());
            }
            case 11:
                return new Json(c.text());
            case 12:
                return LocalDate.ofEpochDay(
                        ByteBuffer.wrap(c.take(4)).order(ByteOrder.LITTLE_ENDIAN).getInt());
            case 13: {
                long micros = ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).getLong();
                return LocalTime.ofNanoOfDay(micros * 1000);
            }
            case 14: {
                long micros = ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).getLong();
                return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L),
                        Math.floorMod(micros, 1_000_000L) * 1000);
            }
            case 15: {
                BigInteger minor = i128FromLe(c.take(16), 0);
                String currency = new String(c.take(3), StandardCharsets.US_ASCII);
                return new Money(minor, currency);
            }
            case 16:
                return new Percentage(
                        ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).getLong());
            case 17:
                return new Email(c.text());
            case 18:
                return new Phone(c.text());
            case 19: {
                ByteBuffer bb = ByteBuffer.wrap(c.take(16)).order(ByteOrder.LITTLE_ENDIAN);
                return new GeoPoint(bb.getDouble(), bb.getDouble());
            }
            default:
                throw new IllegalArgumentException("unknown value tag " + tag);
        }
    }
}
