package io.vazi

// UNTESTED-NO-TOOLCHAIN: written against docs/VZP_PROTOCOL.md mirroring
// the tested Rust/TypeScript/Python SDKs; no Kotlin/JVM toolchain
// exists on the build machine, so this has never been compiled or run.

import java.io.ByteArrayOutputStream
import java.math.BigDecimal
import java.math.BigInteger
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Instant
import java.time.LocalDate
import java.time.LocalTime
import java.util.UUID

/**
 * Typed VZP/1 values. Plain Kotlin mapping: null, Boolean, Short, Int,
 * Long, Double, BigDecimal, String, ByteArray, UUID, LocalDate,
 * LocalTime, Instant. Semantic types are the data classes below.
 */
data class Money(val minor: BigInteger, val currency: String) {
    companion object {
        fun of(minor: Long, currency: String): Money =
            Money(BigInteger.valueOf(minor), currency)
    }
}

data class Json(val value: String)
data class Email(val value: String)
data class Phone(val value: String)

/** Hundredths of a percent: 12.5% = 1250. */
data class Percentage(val percentX100: Long)
data class GeoPoint(val lat: Double, val lon: Double)
data class UInt64(val value: BigInteger)

object Values {
    private fun putLenBytes(out: ByteArrayOutputStream, b: ByteArray) {
        out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(b.size).array())
        out.write(b)
    }

    private fun i128le(v: BigInteger): ByteArray {
        val limit = BigInteger.ONE.shiftLeft(127)
        require(v < limit && v >= limit.negate()) { "value does not fit in i128: $v" }
        val be = v.mod(BigInteger.ONE.shiftLeft(128)).toByteArray()
        val le = ByteArray(16)
        for (i in 0 until minOf(be.size, 16)) {
            le[i] = be[be.size - 1 - i]
        }
        return le
    }

    private fun i128FromLe(b: ByteArray): BigInteger {
        val be = ByteArray(16)
        for (i in 0 until 16) {
            be[i] = b[15 - i]
        }
        var u = BigInteger(1, be)
        if (b[15].toInt() and 0x80 != 0) {
            u = u.subtract(BigInteger.ONE.shiftLeft(128))
        }
        return u
    }

    /** Phase-0 versioned value encoding: version byte + tag + LE body. */
    fun encode(v: Any?): ByteArray {
        val out = ByteArrayOutputStream()
        out.write(1)
        when (v) {
            null -> out.write(0)
            is Boolean -> {
                out.write(1)
                out.write(if (v) 1 else 0)
            }
            is Short -> {
                out.write(2)
                out.write(ByteBuffer.allocate(2).order(ByteOrder.LITTLE_ENDIAN).putShort(v).array())
            }
            is Int -> {
                out.write(3)
                out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(v).array())
            }
            is Long -> {
                out.write(4)
                out.write(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array())
            }
            is UInt64 -> {
                out.write(5)
                out.write(i128le(v.value).copyOf(8))
            }
            is Double -> {
                out.write(6)
                out.write(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(v).array())
            }
            is BigDecimal -> {
                out.write(7)
                var scaled = v.unscaledValue()
                var scale = v.scale()
                if (scale < 0) {
                    scaled = scaled.multiply(BigInteger.TEN.pow(-scale))
                    scale = 0
                }
                out.write(i128le(scaled))
                out.write(scale)
            }
            is String -> {
                out.write(8)
                putLenBytes(out, v.toByteArray(Charsets.UTF_8))
            }
            is ByteArray -> {
                out.write(9)
                putLenBytes(out, v)
            }
            is UUID -> {
                out.write(10)
                val bb = ByteBuffer.allocate(16)
                bb.putLong(v.mostSignificantBits)
                bb.putLong(v.leastSignificantBits)
                out.write(bb.array())
            }
            is Json -> {
                out.write(11)
                putLenBytes(out, v.value.toByteArray(Charsets.UTF_8))
            }
            is LocalDate -> {
                out.write(12)
                out.write(
                    ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                        .putInt(v.toEpochDay().toInt()).array()
                )
            }
            is LocalTime -> {
                out.write(13)
                out.write(
                    ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(v.toNanoOfDay() / 1000).array()
                )
            }
            is Instant -> {
                out.write(14)
                val micros = v.epochSecond * 1_000_000L + v.nano / 1000
                out.write(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(micros).array())
            }
            is Money -> {
                require(v.currency.length == 3 && v.currency == v.currency.uppercase()) {
                    "invalid currency: ${v.currency}"
                }
                out.write(15)
                out.write(i128le(v.minor))
                out.write(v.currency.toByteArray(Charsets.US_ASCII))
            }
            is Percentage -> {
                out.write(16)
                out.write(
                    ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(v.percentX100).array()
                )
            }
            is Email -> {
                out.write(17)
                putLenBytes(out, v.value.toByteArray(Charsets.UTF_8))
            }
            is Phone -> {
                out.write(18)
                putLenBytes(out, v.value.toByteArray(Charsets.UTF_8))
            }
            is GeoPoint -> {
                out.write(19)
                out.write(
                    ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
                        .putDouble(v.lat).putDouble(v.lon).array()
                )
            }
            else -> throw IllegalArgumentException(
                "cannot encode value of type ${v.javaClass.name}"
            )
        }
        return out.toByteArray()
    }

    private class Cursor(val buf: ByteArray) {
        var pos = 0

        fun take(n: Int): ByteArray {
            require(pos + n <= buf.size) { "truncated value encoding" }
            val s = buf.copyOfRange(pos, pos + n)
            pos += n
            return s
        }

        fun text(): String {
            val len = ByteBuffer.wrap(take(4)).order(ByteOrder.LITTLE_ENDIAN).int
            return String(take(len), Charsets.UTF_8)
        }
    }

    fun decode(buf: ByteArray): Any? {
        val c = Cursor(buf)
        val version = c.take(1)[0].toInt()
        require(version == 1) { "unsupported value encoding version $version" }
        return when (val tag = c.take(1)[0].toInt()) {
            0 -> null
            1 -> c.take(1)[0].toInt() != 0
            2 -> ByteBuffer.wrap(c.take(2)).order(ByteOrder.LITTLE_ENDIAN).short
            3 -> ByteBuffer.wrap(c.take(4)).order(ByteOrder.LITTLE_ENDIAN).int
            4 -> ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).long
            5 -> {
                val b = c.take(8)
                val be = ByteArray(8)
                for (i in 0 until 8) {
                    be[i] = b[7 - i]
                }
                UInt64(BigInteger(1, be))
            }
            6 -> ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).double
            7 -> {
                val scaled = i128FromLe(c.take(16))
                val scale = c.take(1)[0].toInt() and 0xff
                BigDecimal(scaled, scale)
            }
            8 -> c.text()
            9 -> {
                val len = ByteBuffer.wrap(c.take(4)).order(ByteOrder.LITTLE_ENDIAN).int
                c.take(len)
            }
            10 -> {
                val bb = ByteBuffer.wrap(c.take(16))
                UUID(bb.long, bb.long)
            }
            11 -> Json(c.text())
            12 -> LocalDate.ofEpochDay(
                ByteBuffer.wrap(c.take(4)).order(ByteOrder.LITTLE_ENDIAN).int.toLong()
            )
            13 -> LocalTime.ofNanoOfDay(
                ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).long * 1000
            )
            14 -> {
                val micros = ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).long
                Instant.ofEpochSecond(
                    Math.floorDiv(micros, 1_000_000L),
                    Math.floorMod(micros, 1_000_000L) * 1000
                )
            }
            15 -> {
                val minor = i128FromLe(c.take(16))
                Money(minor, String(c.take(3), Charsets.US_ASCII))
            }
            16 -> Percentage(ByteBuffer.wrap(c.take(8)).order(ByteOrder.LITTLE_ENDIAN).long)
            17 -> Email(c.text())
            18 -> Phone(c.text())
            19 -> {
                val bb = ByteBuffer.wrap(c.take(16)).order(ByteOrder.LITTLE_ENDIAN)
                GeoPoint(bb.double, bb.double)
            }
            else -> throw IllegalArgumentException("unknown value tag $tag")
        }
    }
}
