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
	"context"
	"encoding/binary"
	"io"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j/internal/errorutil"
	rio "github.com/neo4j/neo4j-go-driver/v6/neo4j/internal/racing"
)

// dechunkMessage takes a buffer to be reused and returns the reusable buffer
// (might have been reallocated to handle growth), the message buffer and
// error.
// Each read stops on ctx or the readTimeout hint.
// A message larger than maxMessageSize, when it is above 0, fails with a MessageTooLargeError before its chunk is read
func dechunkMessage(ctx context.Context, conn io.Reader, msgBuf []byte, readTimeout time.Duration, maxMessageSize int) ([]byte, []byte, error) {

	sizeBuf := []byte{0x00, 0x00}
	off := 0

	for {
		if err := readFull(ctx, conn, sizeBuf, readTimeout); err != nil {
			return msgBuf, nil, processReadError(err, ctx, readTimeout)
		}
		chunkSize := int(binary.BigEndian.Uint16(sizeBuf))
		if chunkSize == 0 {
			if off > 0 {
				return msgBuf, msgBuf[:off], nil
			}
			// Got a nop chunk
			continue
		}

		if maxMessageSize > 0 && off+chunkSize > maxMessageSize {
			return msgBuf, nil, &errorutil.MessageTooLargeError{MaxMessageSize: maxMessageSize}
		}

		// Need to expand buffer
		if (off + chunkSize) > cap(msgBuf) {
			newMsgBuf := make([]byte, (off+chunkSize)+4096)
			copy(newMsgBuf, msgBuf)
			msgBuf = newMsgBuf
		}
		// Read the chunk into buffer
		if err := readFull(ctx, conn, msgBuf[off:(off+chunkSize)], readTimeout); err != nil {
			return msgBuf, nil, processReadError(err, ctx, readTimeout)
		}
		off += chunkSize
	}
}

func readFull(ctx context.Context, conn io.Reader, buf []byte, readTimeout time.Duration) error {
	if socket, ok := conn.(*socketConnection); ok {
		_, err := socket.readFull(ctx, buf, readTimeout)
		return err
	}
	if readTimeout >= 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, readTimeout)
		defer cancel()
	}
	_, err := rio.NewRacingReader(conn).ReadFull(ctx, buf)
	return err
}

func processReadError(err error, ctx context.Context, readTimeout time.Duration) error {
	if errorutil.IsTimeoutError(err) {
		return &errorutil.ConnectionReadTimeout{
			UserContext: ctx,
			ReadTimeout: readTimeout,
			Err:         err,
		}
	}
	if err == context.Canceled {
		return &errorutil.ConnectionReadCanceled{
			Err: err,
		}
	}
	return err
}
