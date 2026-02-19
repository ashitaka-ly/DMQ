package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"dmq/internal/logstore"
	"dmq/internal/offset"
)

func main() {
	ls, err := logstore.New("data/logs", 3)
	if err != nil {
		log.Fatal(err)
	}
	defer ls.Close()
	osf, err := offset.New("data/offsets")
	if err != nil {
		log.Fatal(err)
	}

	ln, err := net.Listen("tcp", ":6000")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Broker listening on :6000")

	// context + signal for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	var wg sync.WaitGroup

	// accept loop in goroutine so we can stop by closing listener
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				select {
				case <-ctx.Done():
					return
				default:
					log.Println("accept error:", err)
					continue
				}
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				handleConn(c, ls, osf)
			}(conn)
		}
	}()

	// wait for signal
	<-sigCh
	log.Println("shutting down broker...")
	// stop accepting
	cancel()
	_ = ln.Close()

	// wait for handlers to finish with timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		log.Println("all handlers done")
	case <-time.After(5 * time.Second):
		log.Println("timeout waiting for handlers, forcing shutdown")
	}

	// close logstore (flush and close files)
	if err := ls.Close(); err != nil {
		log.Println("error closing logstore:", err)
	}
}

// Protocol:
// PUBLISH <topic> <message>  -> returns OK <offset>
// PULL <topic> <subscription> <maxBytes> -> returns series of lines: MSG <offset> <timestamp> <payload> ... END <nextOffset>
// ACK <topic> <subscription> <offset> -> commit offset, returns OK

func handleConn(conn net.Conn, ls *logstore.LogStore, osf *offset.OffsetStore) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			if err != io.EOF {
				log.Println("read error:", err)
			}
			return
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, " ", 4)
		cmd := strings.ToUpper(parts[0])
		switch cmd {
		case "PUBLISH":
			// framed publish: header line contains topic, then 4-byte big-endian length and payload bytes
			if len(parts) < 2 {
				fmt.Fprintln(conn, "ERR missing topic")
				continue
			}
			topic := parts[1]
			var lenBuf [4]byte
			if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
				fmt.Fprintln(conn, "ERR read length:", err)
				continue
			}
			payloadLen := int(binary.BigEndian.Uint32(lenBuf[:]))
			if payloadLen < 0 || payloadLen > 10*1024*1024 {
				fmt.Fprintln(conn, "ERR invalid payload length")
				continue
			}
			payload := make([]byte, payloadLen)
			if _, err := io.ReadFull(r, payload); err != nil {
				fmt.Fprintln(conn, "ERR read payload:", err)
				continue
			}
			off, err := ls.Append(topic, payload)
			if err != nil {
				fmt.Fprintln(conn, "ERR", err)
				continue
			}
			fmt.Fprintln(conn, "OK", off)

		case "PULL":
			if len(parts) < 4 {
				fmt.Fprintln(conn, "ERR missing args")
				continue
			}
			topic := parts[1]
			subscription := parts[2]
			maxBytes, _ := strconv.Atoi(parts[3])
			// start from committed offset
			off, err := osf.Get(topic, subscription)
			if err != nil {
				fmt.Fprintln(conn, "ERR", err)
				continue
			}
			entries, next, err := ls.Read(topic, off, maxBytes)
			if err != nil {
				fmt.Fprintln(conn, "ERR", err)
				continue
			}
			for _, e := range entries {
				// send header: MSG <offset> <timestamp> <payloadLen>\n
				fmt.Fprintf(conn, "MSG %d %d %d\n", e.Offset, e.Timestamp, len(e.Payload))
				if len(e.Payload) > 0 {
					if _, err := conn.Write(e.Payload); err != nil {
						log.Println("write payload err:", err)
						break
					}
				}
			}
			fmt.Fprintln(conn, "END", next)

		case "ACK":
			if len(parts) < 4 {
				fmt.Fprintln(conn, "ERR missing args")
				continue
			}
			topic := parts[1]
			subscription := parts[2]
			offStr := parts[3]
			off, err := strconv.ParseUint(offStr, 10, 64)
			if err != nil {
				fmt.Fprintln(conn, "ERR invalid offset")
				continue
			}
			if err := osf.Commit(topic, subscription, off); err != nil {
				fmt.Fprintln(conn, "ERR", err)
				continue
			}
			fmt.Fprintln(conn, "OK")

		case "QUIT":
			fmt.Fprintln(conn, "BYE")
			return

		default:
			fmt.Fprintln(conn, "ERR unknown command")
		}
	}
}
