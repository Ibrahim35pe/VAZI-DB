// Package vazi is the Vazi DB Go client SDK over VZP/1.
//
// UNTESTED-NO-TOOLCHAIN: this source was written against
// docs/VZP_PROTOCOL.md and mirrors the tested Rust/TypeScript/Python
// SDKs, but no Go toolchain exists on the build machine, so it has
// never been compiled or run. Do not claim it works until
// `go test ./...` passes against a live server (see README.md).
package vazi

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"
)

// Semantic value types. Plain Go mapping: nil=null, bool, int16,
// int32, int64 (also plain int), uint64, float64, string=text,
// []byte=binary, time.Time=timestamp (UTC).
type Money struct {
	Minor    *big.Int // minor units (cents/piasters), exact i128 on the wire
	Currency string   // 3 uppercase letters, e.g. "USD"
}

func MoneyOf(minor int64, currency string) Money {
	return Money{Minor: big.NewInt(minor), Currency: currency}
}

type Decimal struct {
	Scaled *big.Int
	Scale  uint8
}

func DecimalOf(scaled int64, scale uint8) Decimal {
	return Decimal{Scaled: big.NewInt(scaled), Scale: scale}
}

type UUID [16]byte

func ParseUUID(s string) (UUID, error) {
	var u UUID
	hex := strings.ReplaceAll(s, "-", "")
	if len(hex) != 32 {
		return u, fmt.Errorf("invalid uuid %q", s)
	}
	for i := 0; i < 16; i++ {
		var v int
		if _, err := fmt.Sscanf(hex[i*2:i*2+2], "%02x", &v); err != nil {
			return u, fmt.Errorf("invalid uuid %q", s)
		}
		u[i] = byte(v)
	}
	return u, nil
}

func (u UUID) String() string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])
}

type Json string
type Email string
type Phone string
type Percentage int64 // hundredths of a percent: 12.5% = 1250
type GeoPoint struct{ Lat, Lon float64 }
type Date struct{ Days int32 }     // days since 1970-01-01
type TimeOfDay struct{ Micros int64 } // microseconds since midnight

func DateOf(year int, month time.Month, day int) Date {
	t := time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
	return Date{Days: int32(t.Unix() / 86400)}
}

func (d Date) Time() time.Time {
	return time.Unix(int64(d.Days)*86400, 0).UTC()
}

func putLenBytes(out []byte, b []byte) []byte {
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], uint32(len(b)))
	out = append(out, tmp[:]...)
	return append(out, b...)
}

// encodeI128 writes a signed 128-bit little-endian two's-complement value.
func encodeI128(out []byte, v *big.Int) ([]byte, error) {
	if v == nil {
		v = big.NewInt(0)
	}
	limit := new(big.Int).Lsh(big.NewInt(1), 127)
	if v.Cmp(limit) >= 0 || v.Cmp(new(big.Int).Neg(limit)) < 0 {
		return nil, fmt.Errorf("value %s does not fit in i128", v.String())
	}
	mod := new(big.Int).Lsh(big.NewInt(1), 128)
	u := new(big.Int).Mod(v, mod)
	b := u.Bytes() // big-endian, minimal
	for i := 0; i < 16; i++ {
		var by byte
		if i < len(b) {
			by = b[len(b)-1-i]
		}
		out = append(out, by)
	}
	return out, nil
}

func decodeI128(b []byte) *big.Int {
	be := make([]byte, 16)
	for i := 0; i < 16; i++ {
		be[i] = b[15-i]
	}
	u := new(big.Int).SetBytes(be)
	if b[15]&0x80 != 0 {
		u.Sub(u, new(big.Int).Lsh(big.NewInt(1), 128))
	}
	return u
}

// EncodeValue is the Phase-0 versioned value encoding (version+tag+LE body).
func EncodeValue(v interface{}) ([]byte, error) {
	out := []byte{1}
	switch x := v.(type) {
	case nil:
		out = append(out, 0)
	case bool:
		out = append(out, 1)
		if x {
			out = append(out, 1)
		} else {
			out = append(out, 0)
		}
	case int16:
		out = append(out, 2)
		var tmp [2]byte
		binary.LittleEndian.PutUint16(tmp[:], uint16(x))
		out = append(out, tmp[:]...)
	case int32:
		out = append(out, 3)
		var tmp [4]byte
		binary.LittleEndian.PutUint32(tmp[:], uint32(x))
		out = append(out, tmp[:]...)
	case int:
		return EncodeValue(int64(x))
	case int64:
		out = append(out, 4)
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], uint64(x))
		out = append(out, tmp[:]...)
	case uint64:
		out = append(out, 5)
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], x)
		out = append(out, tmp[:]...)
	case float64:
		out = append(out, 6)
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(x))
		out = append(out, tmp[:]...)
	case Decimal:
		out = append(out, 7)
		var err error
		out, err = encodeI128(out, x.Scaled)
		if err != nil {
			return nil, err
		}
		out = append(out, x.Scale)
	case string:
		out = append(out, 8)
		out = putLenBytes(out, []byte(x))
	case []byte:
		out = append(out, 9)
		out = putLenBytes(out, x)
	case UUID:
		out = append(out, 10)
		out = append(out, x[:]...)
	case Json:
		out = append(out, 11)
		out = putLenBytes(out, []byte(string(x)))
	case Date:
		out = append(out, 12)
		var tmp [4]byte
		binary.LittleEndian.PutUint32(tmp[:], uint32(x.Days))
		out = append(out, tmp[:]...)
	case TimeOfDay:
		out = append(out, 13)
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], uint64(x.Micros))
		out = append(out, tmp[:]...)
	case time.Time:
		out = append(out, 14)
		micros := x.UTC().UnixMicro()
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], uint64(micros))
		out = append(out, tmp[:]...)
	case Money:
		if len(x.Currency) != 3 || strings.ToUpper(x.Currency) != x.Currency {
			return nil, fmt.Errorf("invalid currency %q", x.Currency)
		}
		out = append(out, 15)
		var err error
		out, err = encodeI128(out, x.Minor)
		if err != nil {
			return nil, err
		}
		out = append(out, []byte(x.Currency)...)
	case Percentage:
		out = append(out, 16)
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], uint64(int64(x)))
		out = append(out, tmp[:]...)
	case Email:
		out = append(out, 17)
		out = putLenBytes(out, []byte(string(x)))
	case Phone:
		out = append(out, 18)
		out = putLenBytes(out, []byte(string(x)))
	case GeoPoint:
		out = append(out, 19)
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(x.Lat))
		out = append(out, tmp[:]...)
		binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(x.Lon))
		out = append(out, tmp[:]...)
	default:
		return nil, fmt.Errorf("cannot encode value of type %T", v)
	}
	return out, nil
}

type valueReader struct {
	buf []byte
	pos int
}

func (r *valueReader) take(n int) ([]byte, error) {
	if r.pos+n > len(r.buf) {
		return nil, fmt.Errorf("truncated value encoding")
	}
	s := r.buf[r.pos : r.pos+n]
	r.pos += n
	return s, nil
}

func (r *valueReader) text() (string, error) {
	lb, err := r.take(4)
	if err != nil {
		return "", err
	}
	b, err := r.take(int(binary.LittleEndian.Uint32(lb)))
	return string(b), err
}

// DecodeValue reverses EncodeValue.
func DecodeValue(buf []byte) (interface{}, error) {
	r := &valueReader{buf: buf}
	ver, err := r.take(1)
	if err != nil {
		return nil, err
	}
	if ver[0] != 1 {
		return nil, fmt.Errorf("unsupported value encoding version %d", ver[0])
	}
	tagB, err := r.take(1)
	if err != nil {
		return nil, err
	}
	switch tagB[0] {
	case 0:
		return nil, nil
	case 1:
		b, err := r.take(1)
		return b[0] != 0, err
	case 2:
		b, err := r.take(2)
		if err != nil {
			return nil, err
		}
		return int16(binary.LittleEndian.Uint16(b)), nil
	case 3:
		b, err := r.take(4)
		if err != nil {
			return nil, err
		}
		return int32(binary.LittleEndian.Uint32(b)), nil
	case 4:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return int64(binary.LittleEndian.Uint64(b)), nil
	case 5:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return binary.LittleEndian.Uint64(b), nil
	case 6:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
	case 7:
		b, err := r.take(16)
		if err != nil {
			return nil, err
		}
		scaled := decodeI128(b)
		s, err := r.take(1)
		if err != nil {
			return nil, err
		}
		return Decimal{Scaled: scaled, Scale: s[0]}, nil
	case 8:
		return r.text()
	case 9:
		lb, err := r.take(4)
		if err != nil {
			return nil, err
		}
		b, err := r.take(int(binary.LittleEndian.Uint32(lb)))
		if err != nil {
			return nil, err
		}
		cp := make([]byte, len(b))
		copy(cp, b)
		return cp, nil
	case 10:
		b, err := r.take(16)
		if err != nil {
			return nil, err
		}
		var u UUID
		copy(u[:], b)
		return u, nil
	case 11:
		s, err := r.text()
		return Json(s), err
	case 12:
		b, err := r.take(4)
		if err != nil {
			return nil, err
		}
		return Date{Days: int32(binary.LittleEndian.Uint32(b))}, nil
	case 13:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return TimeOfDay{Micros: int64(binary.LittleEndian.Uint64(b))}, nil
	case 14:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return time.UnixMicro(int64(binary.LittleEndian.Uint64(b))).UTC(), nil
	case 15:
		b, err := r.take(16)
		if err != nil {
			return nil, err
		}
		minor := decodeI128(b)
		cur, err := r.take(3)
		if err != nil {
			return nil, err
		}
		return Money{Minor: minor, Currency: string(cur)}, nil
	case 16:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		return Percentage(int64(binary.LittleEndian.Uint64(b))), nil
	case 17:
		s, err := r.text()
		return Email(s), err
	case 18:
		s, err := r.text()
		return Phone(s), err
	case 19:
		b, err := r.take(16)
		if err != nil {
			return nil, err
		}
		return GeoPoint{
			Lat: math.Float64frombits(binary.LittleEndian.Uint64(b[0:8])),
			Lon: math.Float64frombits(binary.LittleEndian.Uint64(b[8:16])),
		}, nil
	default:
		return nil, fmt.Errorf("unknown value tag %d", tagB[0])
	}
}
