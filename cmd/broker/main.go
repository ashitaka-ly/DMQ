package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"

	"dmq/internal/pubsub"
)

func main() {
	b := pubsub.New()
	ln, err := net.Listen("tcp", ":6000")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Broker listening on :6000")
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Println("accept error:", err)
			continue
		}
		go handleConn(conn, b)
	}
}

func handleConn(conn net.Conn, b *pubsub.Broker) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, " ", 3)
		cmd := strings.ToUpper(parts[0])
		switch cmd {
		case "PUBLISH":
			if len(parts) < 3 {
				fmt.Fprintln(conn, "ERR missing args")
				continue
			}
			topic := parts[1]
			msg := parts[2]
			b.Publish(topic, msg)
			fmt.Fprintln(conn, "OK")
		case "SUBSCRIBE":
			if len(parts) < 2 {
				fmt.Fprintln(conn, "ERR missing topic")
				continue
			}
			topic := parts[1]
			ch := b.Subscribe(topic)
			fmt.Fprintln(conn, "OK SUBSCRIBED", topic)
			for m := range ch {
				if _, err := fmt.Fprintln(conn, m); err != nil {
					b.Unsubscribe(topic, ch)
					return
				}
			}
		case "QUIT":
			fmt.Fprintln(conn, "BYE")
			return
		default:
			fmt.Fprintln(conn, "ERR unknown command")
		}
	}
}
