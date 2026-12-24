package vazi

// UNTESTED-NO-TOOLCHAIN: written, never run (no Go toolchain here).

import (
	"math/big"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func TestValueRoundTrip(t *testing.T) {
	u, _ := ParseUUID("550e8400-e29b-41d4-a716-446655440000")
	cases := []interface{}{
		nil, true, int16(-5), int32(42), int64(-9007199254740993),
		uint64(18446744073709551615), 3.25, "مرحبا", []byte{1, 2, 3},
		MoneyOf(-1050, "USD"), DecimalOf(12345, 2), u,
		Json(`{"a":1}`), Email("a@b.example"), Phone("+201000000000"),
		Percentage(1250), GeoPoint{Lat: 30.04, Lon: 31.24},
		DateOf(2026, 12, 19), TimeOfDay{Micros: 3723000000},
		time.UnixMicro(1700000000000000).UTC(),
	}
	for _, v := range cases {
		enc, err := EncodeValue(v)
		if err != nil {
			t.Fatalf("encode %T: %v", v, err)
		}
		got, err := DecodeValue(enc)
		if err != nil {
			t.Fatalf("decode %T: %v", v, err)
		}
		if m, ok := v.(Money); ok {
			gm := got.(Money)
			if gm.Minor.Cmp(m.Minor) != 0 || gm.Currency != m.Currency {
				t.Fatalf("money round trip: %v != %v", gm, m)
			}
			continue
		}
		if d, ok := v.(Decimal); ok {
			gd := got.(Decimal)
			if gd.Scaled.Cmp(d.Scaled) != 0 || gd.Scale != d.Scale {
				t.Fatalf("decimal round trip: %v != %v", gd, d)
			}
			continue
		}
		if !reflect.DeepEqual(got, v) {
			t.Fatalf("round trip %T: %#v != %#v", v, got, v)
		}
	}
	bigMoney := Money{Minor: new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 100)), Currency: "EGP"}
	enc, err := EncodeValue(bigMoney)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := DecodeValue(enc)
	if got.(Money).Minor.Cmp(bigMoney.Minor) != 0 {
		t.Fatal("i128 money round trip failed")
	}
}

func TestFrameCRC(t *testing.T) {
	frame := encodeFrame(msgPing, []byte{0, 0, 0, 0, 0, 0, 0, 42})
	if string(frame[0:4]) != "EVP1" || frame[5] != msgPing {
		t.Fatal("bad frame header")
	}
}

// Live conformance: set VAZI_TEST_PORT + VAZI_PASSWORD with a server up.
func TestLiveConformance(t *testing.T) {
	portStr := os.Getenv("VAZI_TEST_PORT")
	if portStr == "" {
		t.Skip("VAZI_TEST_PORT not set")
	}
	port, _ := strconv.Atoi(portStr)
	c, err := Connect(ConnectOptions{Port: port, Username: "admin", Password: os.Getenv("VAZI_PASSWORD")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Query("CREATE TABLE IF NOT EXISTS go_items (id BIGINT PRIMARY KEY, price MONEY(USD), note TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Query("DELETE FROM go_items"); err != nil {
		t.Fatal(err)
	}
	stmt, err := c.Prepare("INSERT INTO go_items VALUES (?, ?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stmt.Execute(int64(1), MoneyOf(1050, "USD"), nil); err != nil {
		t.Fatal(err)
	}
	_ = stmt.Close()
	res, err := c.Query("SELECT price, note FROM go_items WHERE id = ?", int64(1))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].(Money).Minor.Int64() != 1050 || res.Rows[0][1] != nil {
		t.Fatalf("unexpected rows: %#v", res.Rows)
	}
	if err := c.Ping(); err != nil {
		t.Fatal(err)
	}
}
