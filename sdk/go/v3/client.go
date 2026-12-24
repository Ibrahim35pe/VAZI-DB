package vazi

// UNTESTED-NO-TOOLCHAIN: see values.go / README.md.

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

const (
	protocolVersion = 1
	defaultMaxFrame = 160 * 1024 * 1024
)

const (
	msgHello         = 1
	msgAuth          = 2
	msgQuery         = 3
	msgPrepare       = 4
	msgExecute       = 5
	msgBegin         = 6
	msgCommit        = 7
	msgRollback      = 8
	msgPing          = 9
	msgBye           = 10
	msgClosePrepared = 11

	msgHelloOK     = 101
	msgAuthOK      = 102
	msgResultBegin = 103
	msgRowBatch    = 104
	msgResultEnd   = 105
	msgPrepared    = 106
	msgOK          = 107
	msgPong        = 108
	msgError       = 109
	msgByeOK       = 110
)

// Error is an VAZI error with its stable numeric code.
type Error struct {
	Code    uint32
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("[VAZI-%d] %s", e.Code, e.Message) }

type ConnectOptions struct {
	Host           string // default 127.0.0.1
	Port           int    // default 7654
	Database       string // "" = server default
	Username       string
	Password       string
	SchemaRevision *uint64 // pin; nil = active head
	ClientName     string  // default "vazi-go"
	ClientVersion  string  // default "3.0.0"
	AllowRetired   bool
	MaxFrame       uint32        // default 160 MiB
	Timeout        time.Duration // 0 = default 10s (dial + per-request deadline); negative = no deadline
	// TLSCAPath, when set, enables TLS (VZP over TLS) verified
	// against the CA bundle PEM at this path. For the server's
	// generated self-signed dev certificate, pass its cert.pem
	// (pinning). Empty = plain TCP (default). There is no
	// insecure/skip-verify option.
	TLSCAPath string
	// TLSServerName overrides the name verified against the
	// certificate (and sent as SNI); default is Host.
	TLSServerName string
}

type QueryResult struct {
	Columns        []string
	Rows           [][]interface{}
	RowsAffected   uint64
	Message        string
	PinnedRevision *uint64
}

type writer struct{ buf []byte }

func (w *writer) u8(v byte) *writer { w.buf = append(w.buf, v); return w }
func (w *writer) boolean(v bool) *writer {
	if v {
		return w.u8(1)
	}
	return w.u8(0)
}
func (w *writer) u16(v uint16) *writer {
	var tmp [2]byte
	binary.BigEndian.PutUint16(tmp[:], v)
	w.buf = append(w.buf, tmp[:]...)
	return w
}
func (w *writer) u32(v uint32) *writer {
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], v)
	w.buf = append(w.buf, tmp[:]...)
	return w
}
func (w *writer) u64(v uint64) *writer {
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], v)
	w.buf = append(w.buf, tmp[:]...)
	return w
}
func (w *writer) bytes(b []byte) *writer {
	w.u32(uint32(len(b)))
	w.buf = append(w.buf, b...)
	return w
}
func (w *writer) str(s string) *writer { return w.bytes([]byte(s)) }
func (w *writer) optU64(v *uint64) *writer {
	if v == nil {
		return w.boolean(false)
	}
	w.boolean(true)
	return w.u64(*v)
}
func (w *writer) values(vs []interface{}) error {
	w.u32(uint32(len(vs)))
	for _, v := range vs {
		enc, err := EncodeValue(v)
		if err != nil {
			return err
		}
		w.bytes(enc)
	}
	return nil
}

type reader struct {
	buf []byte
	pos int
}

func (r *reader) take(n int) ([]byte, error) {
	if r.pos+n > len(r.buf) {
		return nil, &Error{Code: 1012, Message: "truncated message payload"}
	}
	s := r.buf[r.pos : r.pos+n]
	r.pos += n
	return s, nil
}
func (r *reader) u8() (byte, error) {
	b, err := r.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}
func (r *reader) boolean() (bool, error) {
	v, err := r.u8()
	if err != nil {
		return false, err
	}
	if v > 1 {
		return false, &Error{Code: 1012, Message: fmt.Sprintf("invalid bool byte %d", v)}
	}
	return v == 1, nil
}
func (r *reader) u16() (uint16, error) {
	b, err := r.take(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(b), nil
}
func (r *reader) u32() (uint32, error) {
	b, err := r.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}
func (r *reader) u64() (uint64, error) {
	b, err := r.take(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b), nil
}
func (r *reader) bytes() ([]byte, error) {
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	return r.take(int(n))
}
func (r *reader) str() (string, error) { b, err := r.bytes(); return string(b), err }
func (r *reader) optU64() (*uint64, error) {
	present, err := r.boolean()
	if err != nil || !present {
		return nil, err
	}
	v, err := r.u64()
	if err != nil {
		return nil, err
	}
	return &v, nil
}
func (r *reader) values() ([]interface{}, error) {
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	// Cap initial capacity: a hostile count must not force a huge
	// preallocation (each value needs >= 4 length bytes anyway).
	capHint := n
	if capHint > 1024 {
		capHint = 1024
	}
	out := make([]interface{}, 0, capHint)
	for i := uint32(0); i < n; i++ {
		b, err := r.bytes()
		if err != nil {
			return nil, err
		}
		v, err := DecodeValue(b)
		if err != nil {
			return nil, &Error{Code: 1012, Message: err.Error()}
		}
		out = append(out, v)
	}
	return out, nil
}
func (r *reader) finish() error {
	if r.pos != len(r.buf) {
		return &Error{Code: 1012, Message: "trailing bytes in message payload"}
	}
	return nil
}

func encodeFrame(msgType byte, payload []byte) []byte {
	frame := make([]byte, 0, 12+len(payload)+4)
	frame = append(frame, []byte("EVP1")...)
	frame = append(frame, protocolVersion, msgType, 0, 0)
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], uint32(len(payload)))
	frame = append(frame, tmp[:]...)
	frame = append(frame, payload...)
	binary.BigEndian.PutUint32(tmp[:], crc32.ChecksumIEEE(frame))
	return append(frame, tmp[:]...)
}

// Client is one VZP/1 connection = one pinned session (revision+lease+txn).
// Safe for concurrent use (requests are serialised; one in flight).
type Client struct {
	conn     net.Conn
	r        *bufio.Reader
	mu       sync.Mutex
	closed   bool
	maxFrame uint32
	timeout  time.Duration

	Database          string
	ServerName        string
	ServerVersion     string
	NegotiatedVersion uint16
	ActiveRevision    *uint64
	Username          string
	Role              string
	PinnedRevision    *uint64
	LeaseID           *uint64
	InTransaction     bool
}

var roleNames = map[byte]string{1: "admin", 2: "readwrite", 3: "readonly"}

// tlsClientConfig builds the verifying TLS config for TLSCAPath:
// the server certificate must chain to a CA in that PEM bundle (or
// be the pinned self-signed cert itself) and match TLSServerName
// (default Host). Verification is always on.
func tlsClientConfig(opts ConnectOptions) (*tls.Config, error) {
	pem, err := os.ReadFile(opts.TLSCAPath)
	if err != nil {
		return nil, &Error{Code: 1012, Message: fmt.Sprintf("cannot read TLS CA bundle %s: %v", opts.TLSCAPath, err)}
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, &Error{Code: 1012, Message: fmt.Sprintf("no CERTIFICATE block in TLS CA bundle %s", opts.TLSCAPath)}
	}
	serverName := opts.TLSServerName
	if serverName == "" {
		serverName = opts.Host
	}
	return &tls.Config{
		RootCAs:    pool,
		ServerName: serverName,
		MinVersion: tls.VersionTLS12,
	}, nil
}

func Connect(opts ConnectOptions) (*Client, error) {
	if opts.Host == "" {
		opts.Host = "127.0.0.1"
	}
	if opts.Port == 0 {
		opts.Port = 7654
	}
	if opts.ClientName == "" {
		opts.ClientName = "vazi-go"
	}
	if opts.ClientVersion == "" {
		opts.ClientVersion = "3.0.0"
	}
	if opts.MaxFrame == 0 {
		opts.MaxFrame = defaultMaxFrame
	}
	if opts.Timeout == 0 {
		opts.Timeout = 10 * time.Second
	}
	if opts.TLSCAPath == "" && opts.TLSServerName != "" {
		// A server name alone must never silently mean plaintext.
		return nil, &Error{Code: 1012, Message: "TLSServerName is set but TLSCAPath is empty: TLS needs a CA bundle (plain TCP is the default)"}
	}
	dialTimeout := opts.Timeout
	if dialTimeout < 0 {
		dialTimeout = 0 // negative Timeout disables deadlines
	}
	dialer := net.Dialer{Timeout: dialTimeout}
	addr := net.JoinHostPort(opts.Host, fmt.Sprintf("%d", opts.Port))
	var conn net.Conn
	var err error
	if opts.TLSCAPath != "" {
		var tlsConfig *tls.Config
		tlsConfig, err = tlsClientConfig(opts)
		if err != nil {
			return nil, err
		}
		// Handshake (with certificate + hostname verification)
		// completes inside Dial; the dialer timeout bounds it.
		conn, err = tls.DialWithDialer(&dialer, "tcp", addr, tlsConfig)
	} else {
		conn, err = dialer.Dial("tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	c := &Client{conn: conn, r: bufio.NewReader(conn), maxFrame: opts.MaxFrame, timeout: opts.Timeout}
	hello := (&writer{}).u16(1).u16(1).str(opts.Database).optU64(opts.SchemaRevision).
		str(opts.ClientName).str(opts.ClientVersion).boolean(opts.AllowRetired)
	payload, err := c.request(msgHello, hello.buf, msgHelloOK)
	if err != nil {
		conn.Close()
		return nil, err
	}
	r := &reader{buf: payload}
	if c.NegotiatedVersion, err = r.u16(); err != nil {
		conn.Close()
		return nil, err
	}
	if c.ServerName, err = r.str(); err != nil {
		conn.Close()
		return nil, err
	}
	if c.ServerVersion, err = r.str(); err != nil {
		conn.Close()
		return nil, err
	}
	if c.Database, err = r.str(); err != nil {
		conn.Close()
		return nil, err
	}
	if c.ActiveRevision, err = r.optU64(); err != nil {
		conn.Close()
		return nil, err
	}
	authRequired, err := r.boolean()
	if err != nil {
		conn.Close()
		return nil, err
	}
	serverMax, err := r.u32()
	if err != nil {
		conn.Close()
		return nil, err
	}
	if serverMax < c.maxFrame {
		c.maxFrame = serverMax
	}
	pinned, err := r.optU64()
	if err != nil {
		conn.Close()
		return nil, err
	}
	lease, err := r.optU64()
	if err != nil {
		conn.Close()
		return nil, err
	}
	roleCode, err := r.u8()
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := r.finish(); err != nil {
		conn.Close()
		return nil, err
	}
	if authRequired {
		if opts.Username == "" {
			conn.Close()
			return nil, &Error{Code: 1010, Message: "server requires AUTH but no username was given"}
		}
		auth := (&writer{}).str(opts.Username).str(opts.Password)
		payload, err := c.request(msgAuth, auth.buf, msgAuthOK)
		if err != nil {
			conn.Close()
			return nil, err
		}
		r = &reader{buf: payload}
		if c.Username, err = r.str(); err != nil {
			conn.Close()
			return nil, err
		}
		roleCode, err = r.u8()
		if err != nil {
			conn.Close()
			return nil, err
		}
		c.Role = roleNames[roleCode]
		if c.PinnedRevision, err = r.optU64(); err != nil {
			conn.Close()
			return nil, err
		}
		if c.LeaseID, err = r.optU64(); err != nil {
			conn.Close()
			return nil, err
		}
		if err := r.finish(); err != nil {
			conn.Close()
			return nil, err
		}
	} else {
		c.Username = "anonymous"
		c.Role = roleNames[roleCode]
		c.PinnedRevision = pinned
		c.LeaseID = lease
	}
	return c, nil
}

func (c *Client) readExact(n int) ([]byte, error) {
	buf := make([]byte, n)
	if _, err := io.ReadFull(c.r, buf); err != nil {
		return nil, &Error{Code: 1012, Message: "connection closed by server: " + err.Error()}
	}
	return buf, nil
}

func (c *Client) readFrame() (byte, []byte, error) {
	header, err := c.readExact(12)
	if err != nil {
		return 0, nil, err
	}
	if string(header[0:4]) != "EVP1" {
		return 0, nil, &Error{Code: 1012, Message: "bad frame magic (not VZP/1)"}
	}
	if header[4] != protocolVersion {
		return 0, nil, &Error{Code: 1004, Message: fmt.Sprintf("unsupported VZP frame version %d", header[4])}
	}
	length := binary.BigEndian.Uint32(header[8:12])
	if length > c.maxFrame {
		return 0, nil, &Error{Code: 1012, Message: fmt.Sprintf("frame payload %d exceeds max_frame %d", length, c.maxFrame)}
	}
	payload, err := c.readExact(int(length))
	if err != nil {
		return 0, nil, err
	}
	crcBytes, err := c.readExact(4)
	if err != nil {
		return 0, nil, err
	}
	body := append(append([]byte{}, header...), payload...)
	if crc32.ChecksumIEEE(body) != binary.BigEndian.Uint32(crcBytes) {
		return 0, nil, &Error{Code: 1012, Message: "frame CRC32 mismatch"}
	}
	return header[5], payload, nil
}

func decodeError(payload []byte) error {
	r := &reader{buf: payload}
	code, err := r.u32()
	if err != nil {
		return err
	}
	message, err := r.str()
	if err != nil {
		return err
	}
	return &Error{Code: code, Message: message}
}

func (c *Client) expect(types ...byte) ([]byte, error) {
	msgType, payload, err := c.readFrame()
	if err != nil {
		return nil, err
	}
	if msgType == msgError {
		return nil, decodeError(payload)
	}
	for _, t := range types {
		if msgType == t {
			return payload, nil
		}
	}
	return nil, &Error{Code: 1012, Message: fmt.Sprintf("unexpected message type %d", msgType)}
}

func (c *Client) send(msgType byte, payload []byte) error {
	if c.closed {
		return &Error{Code: 1012, Message: "client is closed"}
	}
	if c.timeout > 0 {
		_ = c.conn.SetDeadline(time.Now().Add(c.timeout))
	} else {
		_ = c.conn.SetDeadline(time.Time{})
	}
	_, err := c.conn.Write(encodeFrame(msgType, payload))
	return err
}

func (c *Client) request(msgType byte, payload []byte, expected byte) ([]byte, error) {
	if err := c.send(msgType, payload); err != nil {
		return nil, err
	}
	return c.expect(expected)
}

func (c *Client) readResult() (*QueryResult, error) {
	payload, err := c.expect(msgResultBegin)
	if err != nil {
		return nil, err
	}
	r := &reader{buf: payload}
	ncols, err := r.u32()
	if err != nil {
		return nil, err
	}
	if int64(ncols) > int64(len(payload))/4 {
		return nil, &Error{Code: 1012, Message: "column count exceeds result frame size"}
	}
	capHint := ncols
	if capHint > 1024 {
		capHint = 1024
	}
	columns := make([]string, 0, capHint)
	for i := uint32(0); i < ncols; i++ {
		name, err := r.str()
		if err != nil {
			return nil, err
		}
		columns = append(columns, name)
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	var rows [][]interface{}
	for {
		msgType, payload, err := c.readFrame()
		if err != nil {
			return nil, err
		}
		if msgType == msgError {
			return nil, decodeError(payload)
		}
		fr := &reader{buf: payload}
		switch msgType {
		case msgRowBatch:
			n, err := fr.u32()
			if err != nil {
				return nil, err
			}
			for i := uint32(0); i < n; i++ {
				row, err := fr.values()
				if err != nil {
					return nil, err
				}
				rows = append(rows, row)
			}
			if err := fr.finish(); err != nil {
				return nil, err
			}
		case msgResultEnd:
			rowsAffected, err := fr.u64()
			if err != nil {
				return nil, err
			}
			message, err := fr.str()
			if err != nil {
				return nil, err
			}
			totalRows, err := fr.u64()
			if err != nil {
				return nil, err
			}
			pinned, err := fr.optU64()
			if err != nil {
				return nil, err
			}
			if err := fr.finish(); err != nil {
				return nil, err
			}
			if totalRows != uint64(len(rows)) {
				return nil, &Error{Code: 1012, Message: fmt.Sprintf("result row count mismatch: streamed %d, RESULT_END says %d", len(rows), totalRows)}
			}
			if pinned != nil {
				c.PinnedRevision = pinned
			}
			if rows == nil {
				rows = [][]interface{}{}
			}
			return &QueryResult{Columns: columns, Rows: rows, RowsAffected: rowsAffected, Message: message, PinnedRevision: pinned}, nil
		default:
			return nil, &Error{Code: 1012, Message: fmt.Sprintf("unexpected message type %d in result stream", msgType)}
		}
	}
}

func (c *Client) ok(msgType byte, payload []byte) error {
	resp, err := c.request(msgType, payload, msgOK)
	if err != nil {
		return err
	}
	r := &reader{buf: resp}
	if _, err := r.str(); err != nil {
		return err
	}
	if _, err := r.u64(); err != nil {
		return err
	}
	pinned, err := r.optU64()
	if err != nil {
		return err
	}
	inTxn, err := r.boolean()
	if err != nil {
		return err
	}
	if err := r.finish(); err != nil {
		return err
	}
	if pinned != nil {
		c.PinnedRevision = pinned
	}
	c.InTransaction = inTxn
	return nil
}

// Query runs SQL with typed parameters (? / $1 placeholders).
func (c *Client) Query(sql string, params ...interface{}) (*QueryResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := (&writer{}).str(sql)
	if err := w.values(params); err != nil {
		return nil, err
	}
	if err := c.send(msgQuery, w.buf); err != nil {
		return nil, err
	}
	return c.readResult()
}

type PreparedStatement struct {
	client     *Client
	ID         uint64
	ParamCount uint32
	SQL        string
}

func (c *Client) Prepare(sql string) (*PreparedStatement, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	payload, err := c.request(msgPrepare, (&writer{}).str(sql).buf, msgPrepared)
	if err != nil {
		return nil, err
	}
	r := &reader{buf: payload}
	id, err := r.u64()
	if err != nil {
		return nil, err
	}
	count, err := r.u32()
	if err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &PreparedStatement{client: c, ID: id, ParamCount: count, SQL: sql}, nil
}

func (p *PreparedStatement) Execute(params ...interface{}) (*QueryResult, error) {
	p.client.mu.Lock()
	defer p.client.mu.Unlock()
	w := (&writer{}).u64(p.ID)
	if err := w.values(params); err != nil {
		return nil, err
	}
	if err := p.client.send(msgExecute, w.buf); err != nil {
		return nil, err
	}
	return p.client.readResult()
}

func (p *PreparedStatement) Close() error {
	p.client.mu.Lock()
	defer p.client.mu.Unlock()
	return p.client.ok(msgClosePrepared, (&writer{}).u64(p.ID).buf)
}

// Isolation levels for Begin/Transaction.
const (
	IsolationDefault        = "default"
	IsolationReadCommitted  = "read_committed"
	IsolationRepeatableRead = "repeatable_read"
	IsolationSerializable   = "serializable"
)

func (c *Client) Begin(isolation string) error {
	codes := map[string]byte{"default": 0, "read_committed": 1, "repeatable_read": 2, "serializable": 3}
	code, ok := codes[isolation]
	if !ok {
		return &Error{Code: 1001, Message: "unknown isolation: " + isolation}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ok(msgBegin, []byte{code})
}

func (c *Client) Commit() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ok(msgCommit, nil)
}

func (c *Client) Rollback() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ok(msgRollback, nil)
}

// Transaction runs fn in a transaction: commit on success, rollback on error.
func (c *Client) Transaction(isolation string, fn func(*Client) error) error {
	if err := c.Begin(isolation); err != nil {
		return err
	}
	if err := fn(c); err != nil {
		_ = c.Rollback()
		return err
	}
	return c.Commit()
}

// Ping is the heartbeat: it renews the session lease server-side.
func (c *Client) Ping() error {
	nonce := uint64(time.Now().UnixMicro())
	c.mu.Lock()
	defer c.mu.Unlock()
	payload, err := c.request(msgPing, (&writer{}).u64(nonce).buf, msgPong)
	if err != nil {
		return err
	}
	r := &reader{buf: payload}
	echoed, err := r.u64()
	if err != nil {
		return err
	}
	pinned, err := r.optU64()
	if err != nil {
		return err
	}
	lease, err := r.optU64()
	if err != nil {
		return err
	}
	if err := r.finish(); err != nil {
		return err
	}
	if echoed != nonce {
		return &Error{Code: 1012, Message: "PONG nonce mismatch"}
	}
	if pinned != nil {
		c.PinnedRevision = pinned
	}
	if lease != nil {
		c.LeaseID = lease
	}
	return nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	_ = c.conn.SetDeadline(time.Now().Add(time.Second))
	_, _ = c.conn.Write(encodeFrame(msgBye, nil))
	_, _, _ = c.readFrame()
	return c.conn.Close()
}
