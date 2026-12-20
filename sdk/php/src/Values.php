<?php
declare(strict_types=1);

// UNTESTED-NO-TOOLCHAIN: written against docs/VZP_PROTOCOL.md mirroring
// the tested Rust/TypeScript/Python SDKs; no PHP interpreter exists on
// the build machine, so this has never been parsed or run.

namespace Vazi;

/** Money: minor units as a decimal string (exact i128 on the wire). */
final class Money
{
    public function __construct(
        public string $minor,
        public string $currency,
    ) {
    }

    public static function of(int $minor, string $currency): self
    {
        return new self((string) $minor, $currency);
    }
}

/** Decimal: scaled integer as a decimal string + scale. */
final class Decimal
{
    public function __construct(
        public string $scaled,
        public int $scale,
    ) {
    }

    public static function of(int $scaled, int $scale): self
    {
        return new self((string) $scaled, $scale);
    }
}

final class Uuid
{
    public function __construct(public string $bytes) // 16 raw bytes
    {
        if (strlen($bytes) !== 16) {
            throw new \InvalidArgumentException('uuid must be 16 bytes');
        }
    }

    public static function parse(string $s): self
    {
        $hex = str_replace('-', '', $s);
        if (strlen($hex) !== 32 || !ctype_xdigit($hex)) {
            throw new \InvalidArgumentException("invalid uuid: $s");
        }
        $bytes = hex2bin($hex);
        if ($bytes === false) {
            throw new \InvalidArgumentException("invalid uuid: $s");
        }
        return new self($bytes);
    }

    public function __toString(): string
    {
        $h = bin2hex($this->bytes);
        return substr($h, 0, 8) . '-' . substr($h, 8, 4) . '-' . substr($h, 12, 4)
            . '-' . substr($h, 16, 4) . '-' . substr($h, 20, 12);
    }
}

final class Json
{
    public function __construct(public string $value)
    {
    }
}

final class Email
{
    public function __construct(public string $value)
    {
    }
}

final class Phone
{
    public function __construct(public string $value)
    {
    }
}

/** Hundredths of a percent: 12.5% = 1250. */
final class Percentage
{
    public function __construct(public int $percentX100)
    {
    }
}

final class GeoPoint
{
    public function __construct(public float $lat, public float $lon)
    {
    }
}

/** Binary blob (PHP strings are text by default in this SDK). */
final class Binary
{
    public function __construct(public string $bytes)
    {
    }
}

final class Int16
{
    public function __construct(public int $value)
    {
    }
}

final class Int32
{
    public function __construct(public int $value)
    {
    }
}

/** Unsigned 64-bit as a decimal string. */
final class UInt64
{
    public function __construct(public string $value)
    {
    }
}

/** Date: days since 1970-01-01. */
final class Date
{
    public function __construct(public int $days)
    {
    }

    public static function of(int $year, int $month, int $day): self
    {
        $ts = gmmktime(0, 0, 0, $month, $day, $year);
        if ($ts === false) {
            throw new \InvalidArgumentException(
                "invalid date: $year-$month-$day"
            );
        }
        return new self(intdiv($ts, 86400));
    }
}

/** Time of day: microseconds since midnight. */
final class TimeOfDay
{
    public function __construct(public int $micros)
    {
    }
}

/**
 * Typed VZP/1 values. Plain PHP mapping: null, bool, int (int64),
 * float, string (text), DateTimeImmutable (timestamp, UTC). Semantic
 * types are the classes above.
 */
final class Values
{
    private static function lenBytes(string $b): string
    {
        return pack('V', strlen($b)) . $b;
    }

    /** Signed little-endian two's-complement bytes for a PHP int. */
    private static function intLe(int $v, int $n): string
    {
        $out = '';
        for ($i = 0; $i < $n; $i++) {
            $out .= chr($v & 0xff);
            $v >>= 8; // arithmetic shift keeps the sign
        }
        return $out;
    }

    private static function intFromLe(string $b): int
    {
        $v = 0;
        for ($i = strlen($b) - 1; $i >= 0; $i--) {
            $v = ($v << 8) | ord($b[$i]);
        }
        // Sign-extend from the top byte when narrower than 8 bytes.
        $bits = strlen($b) * 8;
        if ($bits < 64 && ($v >> ($bits - 1)) & 1) {
            $v -= 1 << $bits;
        }
        return $v;
    }

    /**
     * Decimal string -> 16-byte LE two's complement (i128).
     * Pure string arithmetic; no bcmath/gmp dependency.
     */
    public static function i128Le(string $decimal): string
    {
        $negative = str_starts_with($decimal, '-');
        $digits = ltrim($negative ? substr($decimal, 1) : $decimal, '0');
        if ($digits === '') {
            return str_repeat("\0", 16);
        }
        // Repeatedly divide the decimal string by 256.
        $bytes = [];
        while ($digits !== '' && $digits !== '0') {
            $quotient = '';
            $remainder = 0;
            $len = strlen($digits);
            for ($i = 0; $i < $len; $i++) {
                $cur = $remainder * 10 + (int) $digits[$i];
                $q = intdiv($cur, 256);
                $remainder = $cur % 256;
                if ($quotient !== '' || $q !== 0) {
                    $quotient .= (string) $q;
                }
            }
            $bytes[] = $remainder;
            $digits = $quotient;
            if (count($bytes) > 16) {
                throw new \InvalidArgumentException("value does not fit in i128: $decimal");
            }
        }
        $out = array_pad($bytes, 16, 0);
        if ($negative) {
            // Two's complement: invert and add one.
            $carry = 1;
            for ($i = 0; $i < 16; $i++) {
                $v = (~$out[$i] & 0xff) + $carry;
                $out[$i] = $v & 0xff;
                $carry = $v >> 8;
            }
            if (($out[15] & 0x80) === 0) {
                throw new \InvalidArgumentException("value does not fit in i128: $decimal");
            }
        } elseif (($out[15] & 0x80) !== 0) {
            throw new \InvalidArgumentException("value does not fit in i128: $decimal");
        }
        $s = '';
        foreach ($out as $b) {
            $s .= chr($b);
        }
        return $s;
    }

    /** 16-byte LE two's complement -> decimal string. */
    public static function i128FromLe(string $b): string
    {
        $bytes = [];
        for ($i = 0; $i < 16; $i++) {
            $bytes[] = ord($b[$i]);
        }
        $negative = ($bytes[15] & 0x80) !== 0;
        if ($negative) {
            $carry = 1;
            for ($i = 0; $i < 16; $i++) {
                $v = (~$bytes[$i] & 0xff) + $carry;
                $bytes[$i] = $v & 0xff;
                $carry = $v >> 8;
            }
        }
        // Repeatedly divide the byte array (LE) by 10.
        $digits = '';
        while (true) {
            $allZero = true;
            foreach ($bytes as $x) {
                if ($x !== 0) {
                    $allZero = false;
                    break;
                }
            }
            if ($allZero) {
                break;
            }
            $remainder = 0;
            for ($i = 15; $i >= 0; $i--) {
                $cur = $remainder * 256 + $bytes[$i];
                $bytes[$i] = intdiv($cur, 10);
                $remainder = $cur % 10;
            }
            $digits = $remainder . $digits;
        }
        if ($digits === '') {
            return '0';
        }
        return $negative ? '-' . $digits : $digits;
    }

    /** Phase-0 versioned value encoding: version byte + tag + LE body. */
    public static function encode(mixed $v): string
    {
        $out = chr(1);
        if ($v === null) {
            $out .= chr(0);
        } elseif (is_bool($v)) {
            $out .= chr(1) . chr($v ? 1 : 0);
        } elseif ($v instanceof Int16) {
            $out .= chr(2) . self::intLe($v->value, 2);
        } elseif ($v instanceof Int32) {
            $out .= chr(3) . self::intLe($v->value, 4);
        } elseif (is_int($v)) {
            $out .= chr(4) . self::intLe($v, 8);
        } elseif ($v instanceof UInt64) {
            $out .= chr(5) . substr(self::i128Le($v->value), 0, 8);
        } elseif (is_float($v)) {
            $out .= chr(6) . pack('e', $v); // double, little-endian
        } elseif ($v instanceof Decimal) {
            $out .= chr(7) . self::i128Le($v->scaled) . chr($v->scale);
        } elseif (is_string($v)) {
            $out .= chr(8) . self::lenBytes($v);
        } elseif ($v instanceof Binary) {
            $out .= chr(9) . self::lenBytes($v->bytes);
        } elseif ($v instanceof Uuid) {
            $out .= chr(10) . $v->bytes;
        } elseif ($v instanceof Json) {
            $out .= chr(11) . self::lenBytes($v->value);
        } elseif ($v instanceof Date) {
            $out .= chr(12) . self::intLe($v->days, 4);
        } elseif ($v instanceof TimeOfDay) {
            $out .= chr(13) . self::intLe($v->micros, 8);
        } elseif ($v instanceof \DateTimeInterface) {
            $micros = (int) $v->format('U') * 1_000_000 + (int) $v->format('u');
            $out .= chr(14) . self::intLe($micros, 8);
        } elseif ($v instanceof Money) {
            if (strlen($v->currency) !== 3 || strtoupper($v->currency) !== $v->currency) {
                throw new \InvalidArgumentException("invalid currency: {$v->currency}");
            }
            $out .= chr(15) . self::i128Le($v->minor) . $v->currency;
        } elseif ($v instanceof Percentage) {
            $out .= chr(16) . self::intLe($v->percentX100, 8);
        } elseif ($v instanceof Email) {
            $out .= chr(17) . self::lenBytes($v->value);
        } elseif ($v instanceof Phone) {
            $out .= chr(18) . self::lenBytes($v->value);
        } elseif ($v instanceof GeoPoint) {
            $out .= chr(19) . pack('e', $v->lat) . pack('e', $v->lon);
        } else {
            throw new \InvalidArgumentException(
                'cannot encode value of type ' . get_debug_type($v)
            );
        }
        return $out;
    }

    public static function decode(string $buf): mixed
    {
        $pos = 0;
        $take = function (int $n) use ($buf, &$pos): string {
            if ($pos + $n > strlen($buf)) {
                throw new \InvalidArgumentException('truncated value encoding');
            }
            $s = substr($buf, $pos, $n);
            $pos += $n;
            return $s;
        };
        $text = function () use ($take): string {
            $len = unpack('V', $take(4))[1];
            return $take($len);
        };
        $version = ord($take(1));
        if ($version !== 1) {
            throw new \InvalidArgumentException(
                "unsupported value encoding version $version"
            );
        }
        $tag = ord($take(1));
        switch ($tag) {
            case 0:
                return null;
            case 1:
                return ord($take(1)) !== 0;
            case 2:
                return self::intFromLe($take(2));
            case 3:
                return self::intFromLe($take(4));
            case 4:
                return self::intFromLe($take(8));
            case 5:
                return new UInt64(self::i128FromLe($take(8) . str_repeat("\0", 8)));
            case 6:
                return unpack('e', $take(8))[1];
            case 7:
                $scaled = self::i128FromLe($take(16));
                $scale = ord($take(1));
                return new Decimal($scaled, $scale);
            case 8:
                return $text();
            case 9:
                return new Binary($text());
            case 10:
                return new Uuid($take(16));
            case 11:
                return new Json($text());
            case 12:
                return new Date(self::intFromLe($take(4)));
            case 13:
                return new TimeOfDay(self::intFromLe($take(8)));
            case 14:
                $micros = self::intFromLe($take(8));
                $secs = intdiv($micros, 1_000_000);
                $micro = $micros - $secs * 1_000_000;
                if ($micro < 0) {
                    $secs--;
                    $micro += 1_000_000;
                }
                $dt = new \DateTimeImmutable('@' . $secs);
                $dt = $dt->modify('+' . $micro . ' microseconds');
                if ($dt === false) {
                    throw new \InvalidArgumentException(
                        'invalid timestamp value'
                    );
                }
                return $dt;
            case 15:
                $minor = self::i128FromLe($take(16));
                return new Money($minor, $take(3));
            case 16:
                return new Percentage(self::intFromLe($take(8)));
            case 17:
                return new Email($text());
            case 18:
                return new Phone($text());
            case 19:
                $lat = unpack('e', $take(8))[1];
                $lon = unpack('e', $take(8))[1];
                return new GeoPoint($lat, $lon);
            default:
                throw new \InvalidArgumentException("unknown value tag $tag");
        }
    }
}
