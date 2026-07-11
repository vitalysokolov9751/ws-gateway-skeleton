// A tiny market-data gateway: exchange WebSocket -> length-prefixed frames -> UDS.
// Reconnects to the exchange with backoff; waits for a consumer if none is attached.
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"log"
	"net"
	"os"
	"time"

	"github.com/coder/websocket"
)

func main() {
	uds := flag.String("uds", "/tmp/gw.sock", "unix domain socket path")
	stream := flag.String("stream", "btcusdt@aggTrade", "binance stream name")
	flag.Parse()

	_ = os.Remove(*uds)
	ln, err := net.Listen("unix", *uds)
	if err != nil {
		log.Fatalf("listen %s: %v", *uds, err)
	}
	defer ln.Close()
	log.Printf("gateway listening on %s, stream=%s", *uds, *stream)

	for {
		conn, err := ln.Accept() // one consumer at a time (skeleton)
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		log.Printf("consumer connected")
		pump(conn, *stream) // returns when consumer drops; then we wait for the next
		conn.Close()
		log.Printf("consumer disconnected")
	}
}

// pump keeps an exchange WS alive (reconnect+backoff) and forwards frames to conn.
func pump(conn net.Conn, stream string) {
	url := "wss://stream.binance.com:9443/ws/" + stream
	backoff := time.Second
	for {
		if err := stream1(conn, url); err != nil {
			log.Printf("ws error: %v (reconnect in %s)", err, backoff)
			time.Sleep(backoff)
			if backoff < 30*time.Second {
				backoff *= 2
			}
			// if the consumer is gone, stop pumping and let main accept a new one
			if !alive(conn) {
				return
			}
			continue
		}
		return
	}
}

func stream1(conn net.Conn, url string) error {
	ctx := context.Background()
	c, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		return err
	}
	defer c.CloseNow()
	c.SetReadLimit(1 << 20)
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return err
		}
		if err := writeFrame(conn, data); err != nil {
			return err // consumer gone → bubble up
		}
	}
}

func writeFrame(conn net.Conn, payload []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := conn.Write(hdr[:]); err != nil {
		return err
	}
	_, err := conn.Write(payload)
	return err
}

func alive(conn net.Conn) bool {
	_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, err := conn.Write([]byte{}) // zero-length probe
	_ = conn.SetWriteDeadline(time.Time{})
	return err == nil
}
