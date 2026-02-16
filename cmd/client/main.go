package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

func usage() {
	fmt.Println("Usage:")
	fmt.Println("  client pub <topic> <message>")
	fmt.Println("  client sub <topic> [subscription]")
	os.Exit(1)
}

func main() {
	if len(os.Args) < 3 {
		usage()
	}
	mode := os.Args[1]
	broker := "localhost:6000"
	switch mode {
	case "pub":
		if len(os.Args) < 4 {
			usage()
		}
		topic := os.Args[2]
		msg := strings.Join(os.Args[3:], " ")
		conn, err := net.Dial("tcp", broker)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		// send framed publish: header line then 4-byte big-endian length and payload
		fmt.Fprintf(conn, "PUBLISH %s\n", topic)
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(msg)))
		if _, err := conn.Write(lenBuf[:]); err != nil {
			log.Fatal(err)
		}
		if _, err := conn.Write([]byte(msg)); err != nil {
			log.Fatal(err)
		}
		resp, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil {
			log.Fatal(err)
		}
		fmt.Print(strings.TrimSpace(resp), "\n")

	case "sub":
		topic := os.Args[2]
		subscription := "default"
		if len(os.Args) >= 4 {
			subscription = os.Args[3]
		}
		conn, err := net.Dial("tcp", broker)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		r := bufio.NewReader(conn)

		// polling loop: send PULL, read messages, ACK
		for {
			// request up to 1MB
			fmt.Fprintf(conn, "PULL %s %s %d\n", topic, subscription, 1024*1024)
			for {
				line, err := r.ReadString('\n')
				if err != nil {
					log.Fatal(err)
				}
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "MSG ") {
					// format: MSG <offset> <timestamp> <payloadLen>\n then payloadLen bytes
					parts := strings.SplitN(line, " ", 4)
					if len(parts) < 4 {
						continue
					}
					off, _ := strconv.ParseUint(parts[1], 10, 64)
					ts := parts[2]
					payloadLen, _ := strconv.Atoi(parts[3])
					payload := make([]byte, payloadLen)
					if payloadLen > 0 {
						if _, err := io.ReadFull(r, payload); err != nil {
							log.Fatal(err)
						}
					}
					fmt.Printf("offset=%d time=%s msg=%s\n", off, ts, string(payload))
				} else if strings.HasPrefix(line, "END ") {
					parts := strings.SplitN(line, " ", 2)
					if len(parts) == 2 {
						noff, _ := strconv.ParseUint(parts[1], 10, 64)
						// commit next offset
						fmt.Fprintf(conn, "ACK %s %s %d\n", topic, subscription, noff)
					}
					break
				} else if strings.HasPrefix(line, "ERR") {
					fmt.Println(line)
					break
				} else {
					// ignore
				}
			}
			time.Sleep(500 * time.Millisecond)
		}

	default:
		usage()
	}
}
