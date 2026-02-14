package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
)

func usage() {
    fmt.Println("Usage:")
    fmt.Println("  client pub <topic> <message>")
    fmt.Println("  client sub <topic>")
    os.Exit(1)
}

func main() {
    if len(os.Args) < 3 {
        usage()
    }
    mode := os.Args[1]
    addr := "localhost:6000"
    switch mode {
    case "pub":
        if len(os.Args) < 4 {
            usage()
        }
        topic := os.Args[2]
        msg := strings.Join(os.Args[3:], " ")
        conn, err := net.Dial("tcp", addr)
        if err != nil {
            log.Fatal(err)
        }
        defer conn.Close()
        fmt.Fprintf(conn, "PUBLISH %s %s\n", topic, msg)
        resp, _ := bufio.NewReader(conn).ReadString('\n')
        fmt.Print(strings.TrimSpace(resp), "\n")
    case "sub":
        topic := os.Args[2]
        conn, err := net.Dial("tcp", addr)
        if err != nil {
            log.Fatal(err)
        }
        defer conn.Close()
        fmt.Fprintf(conn, "SUBSCRIBE %s\n", topic)
        r := bufio.NewReader(conn)
        for {
            line, err := r.ReadString('\n')
            if err != nil {
                log.Fatal(err)
            }
            fmt.Print(strings.TrimSpace(line), "\n")
        }
    default:
        usage()
    }
}
