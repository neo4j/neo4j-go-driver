/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package bolt

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j/internal/errorutil"
	. "github.com/neo4j/neo4j-go-driver/v6/neo4j/internal/testutil"
)

func TestDechunker(t *testing.T) {
	var err error
	prevCap := 0
	var buf []byte
	messages := []struct {
		size uint32
		max  uint16
	}{
		{size: 3, max: 0xffff},
		{size: 1021, max: 0x7},
		{size: 0xffff78, max: 0x30},
		{size: 3, max: 0xffff},
		{size: 1021, max: 0xff90},
		{size: 0xffff78, max: 0xff90},
	}
	for msgi, msg := range messages {
		// Prepare message
		str := &bytes.Buffer{}
		total := msg.size
		this := uint16(0)

		b := byte(0)
		for total > 0 {
			// Write size
			if total > uint32(msg.max) {
				this = msg.max
			} else {
				this = uint16(total)
			}
			buf := []byte{0, 0}
			binary.BigEndian.PutUint16(buf, this)
			str.Write(buf)
			total -= uint32(this)

			// Write data
			buf = make([]byte, int(this))
			for i := range buf {
				buf[i] = b
				b++
			}
			str.Write(buf)
		}
		// Write end of message marker
		str.Write([]byte{0x00, 0x00})

		// Dechunk the message
		var msgBuf []byte
		serv, cli := net.Pipe()
		go func() {
			AssertWriteSucceeds(t, cli, str.Bytes())
		}()
		buf, msgBuf, err = dechunkMessage(context.Background(), socket(serv), buf, -1, 0)
		AssertNoError(t, err)
		AssertLen(t, msgBuf, int(msg.size))
		// Check content of buffer
		b = 0
		for i := range msgBuf {
			if msgBuf[i] != b {
				t.Errorf("Wrong content in buffer at %d, %d vs %d (message %d)", i, msgBuf[i], b, msgi)
				AssertNoError(t, serv.Close())
				AssertNoError(t, cli.Close())
				return
			}
			b++
		}

		// Check that buffer increases or stays put
		if cap(buf) < prevCap {
			t.Errorf("Underlying buffer should be reused")
		}
		prevCap = cap(buf)
		AssertNoError(t, serv.Close())
		AssertNoError(t, cli.Close())
	}
}

func TestDechunkerWithTimeout(outer *testing.T) {
	timeout := time.Millisecond * 600

	transports := map[string]func(net.Conn) io.Reader{
		"over a pipe":              func(conn net.Conn) io.Reader { return conn },
		"over a socket connection": func(conn net.Conn) io.Reader { return socket(conn) },
	}
	for name, transport := range transports {
		outer.Run(name, func(ot *testing.T) {
			ot.Run("Resets connection deadline upon successful reads", func(t *testing.T) {
				serv, cli := net.Pipe()
				defer closePipe(ot, serv, cli)
				go func() {
					time.Sleep(timeout / 2)
					AssertWriteSucceeds(t, cli, []byte{0x00, 0x00})
					time.Sleep(2 * timeout / 3)
					AssertWriteSucceeds(t, cli, []byte{0x00, 0x02, 0xCA, 0xFE})
					time.Sleep(timeout / 2)
					AssertWriteSucceeds(t, cli, []byte{0x00, 0x00})
				}()
				buffer := make([]byte, 2)
				_, _, err := dechunkMessage(context.Background(), transport(serv), buffer, timeout, 0)
				AssertNoError(t, err)
				AssertTrue(t, reflect.DeepEqual(buffer, []byte{0xCA, 0xFE}))
			})

			ot.Run("Fails when connection deadline is reached", func(t *testing.T) {
				serv, cli := net.Pipe()
				defer closePipe(ot, serv, cli)

				_, err := dechunkWithin(t, context.Background(), transport(serv), timeout)

				assertReadTimeout(t, err)
			})

			ot.Run("Fails when a chunk arrives slower than the connection deadline", func(t *testing.T) {
				serv, cli := net.Pipe()
				defer closePipe(ot, serv, cli)
				go func() {
					_, _ = cli.Write([]byte{0x00, 0x04})
					for _, b := range []byte{0xCA, 0xFE, 0xBA, 0xBE} {
						time.Sleep(timeout / 3)
						_, _ = cli.Write([]byte{b})
					}
					_, _ = cli.Write([]byte{0x00, 0x00})
				}()

				_, err := dechunkWithin(t, context.Background(), transport(serv), timeout)

				assertReadTimeout(t, err)
			})

			ot.Run("Fails when connection deadline is reached via context", func(t *testing.T) {
				serv, cli := net.Pipe()
				defer closePipe(ot, serv, cli)
				ctx, cancelFunc := context.WithTimeout(context.Background(), timeout)
				defer cancelFunc()

				_, err := dechunkWithin(t, ctx, transport(serv), -1)

				assertReadTimeout(t, err)
			})
		})
	}
}

func TestDechunkerCancel(outer *testing.T) {
	outer.Run("a cancel is seen when the message is already buffered", func(t *testing.T) {
		c, _ := scripted(t, pendingRead{bytes: append(frame("first"), frame("second")...)})
		ctx, cancel := context.WithCancel(context.Background())
		msg, err := dechunkWithin(t, ctx, c, -1)
		AssertNoError(t, err)
		AssertStringEqual(t, string(msg), "first")
		cancel()
		_, err = dechunkWithin(t, ctx, c, -1)
		var canceled *errorutil.ConnectionReadCanceled
		AssertTrue(t, errors.As(err, &canceled))
	})

	for name, readTimeout := range map[string]time.Duration{"without hint": -1, "with hint": time.Hour} {
		outer.Run(name, func(ot *testing.T) {
			ot.Run("a cancel interrupts a read waiting on the socket", func(t *testing.T) {
				c, _ := scripted(t)
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(50*time.Millisecond, cancel)
				_, err := dechunkWithin(t, ctx, c, readTimeout)
				var canceled *errorutil.ConnectionReadCanceled
				AssertTrue(t, errors.As(err, &canceled))
			})

			ot.Run("close interrupts a read waiting on the socket", func(t *testing.T) {
				c, _ := scripted(t)
				time.AfterFunc(50*time.Millisecond, func() { _ = c.Close() })
				_, err := dechunkWithin(t, context.Background(), c, readTimeout)
				AssertTrue(t, errors.Is(err, net.ErrClosed))
			})
		})
	}
}

func TestDechunkerAllocations(t *testing.T) {
	const runs = 50
	deadline, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	cases := map[string]struct {
		ctx         context.Context
		readTimeout time.Duration
	}{
		"hint":              {context.Background(), time.Hour},
		"deadline":          {deadline, -1},
		"hint and deadline": {deadline, time.Hour},
	}
	// One socket read holds every message, so no read waits.
	c, _ := scripted(t, pendingRead{bytes: bytes.Repeat(frame("record"), (len(cases)+1)*(runs+1))})
	buf := make([]byte, 64)
	allocs := func(ctx context.Context, readTimeout time.Duration) float64 {
		return testing.AllocsPerRun(runs, func() {
			var err error
			buf, _, err = dechunkMessage(ctx, c, buf, readTimeout, 0)
			AssertNoError(t, err)
		})
	}

	plain := allocs(context.Background(), -1)
	for name, test := range cases {
		if got := allocs(test.ctx, test.readTimeout); got > plain {
			t.Errorf("%s: %v allocations per buffered message, want at most %v", name, got, plain)
		}
	}
}

func frame(payload string) []byte {
	msg := []byte{0x00, 0x00}
	binary.BigEndian.PutUint16(msg, uint16(len(payload)))
	msg = append(msg, payload...)
	return append(msg, 0x00, 0x00)
}

// dechunkWithin fails the test instead of hanging when a read never returns.
func dechunkWithin(t *testing.T, ctx context.Context, conn io.Reader, readTimeout time.Duration) ([]byte, error) {
	t.Helper()
	type result struct {
		msg []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		_, msg, err := dechunkMessage(ctx, conn, nil, readTimeout, 0)
		done <- result{msg, err}
	}()
	select {
	case got := <-done:
		return got.msg, got.err
	case <-time.After(5 * time.Second):
		t.Fatal("read blocked")
		return nil, nil
	}
}

func assertReadTimeout(t *testing.T, err error) {
	t.Helper()
	var timeout *errorutil.ConnectionReadTimeout
	if !errors.As(err, &timeout) {
		t.Fatalf("got %v, want a ConnectionReadTimeout", err)
	}
	AssertTrue(t, errors.Is(timeout.Err, context.DeadlineExceeded))
}

func closePipe(t *testing.T, srv, cli net.Conn) {
	AssertNoError(t, srv.Close())
	AssertNoError(t, cli.Close())
}

func TestDechunkerWithMaxMessageSize(outer *testing.T) {
	chunk := func(size int) []byte {
		data := make([]byte, 2+size)
		binary.BigEndian.PutUint16(data, uint16(size))
		return data
	}

	outer.Run("accepts a message of exactly the limit over several chunks", func(t *testing.T) {
		message := append(append(chunk(10), chunk(10)...), 0, 0)
		_, read, err := dechunkMessage(context.Background(), bytes.NewReader(message), nil, -1, 20)
		AssertNoError(t, err)
		AssertIntEqual(t, len(read), 20)
	})

	outer.Run("refuses a message over the limit before reading the chunk that passes it", func(t *testing.T) {
		message := append(chunk(10), 0, 11)
		buffer := make([]byte, 16)
		updated, _, err := dechunkMessage(context.Background(), bytes.NewReader(message), buffer, -1, 20)
		AssertErrorMessageContains(t, err, "MaxMessageSize of 20 bytes")
		AssertIntEqual(t, cap(updated), 16)
	})

	outer.Run("applies no limit by default", func(t *testing.T) {
		message := append(append(chunk(60000), chunk(60000)...), 0, 0)
		_, read, err := dechunkMessage(context.Background(), bytes.NewReader(message), nil, -1, 0)
		AssertNoError(t, err)
		AssertIntEqual(t, len(read), 120000)
	})
}
