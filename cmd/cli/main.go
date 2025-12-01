package main

import (
    "context"
    "flag"
    "fmt"
    "os"
    "runtime"
    "time"

    "tcpudp-tester/internal/loadtester"
)

func main() {
    var (
        proto        = flag.String("proto", "tcp", "Protocol: tcp or udp")
        host         = flag.String("host", "127.0.0.1", "Target host")
        port         = flag.Int("port", 9000, "Target port")
        connections  = flag.Int("conn", 100, "Number of concurrent connections")
        message      = flag.String("msg", "hello", "Message to send")
        intervalMs   = flag.Int("interval", 1000, "Interval between sends (ms)")
        durationSec  = flag.Int("duration", 30, "Test duration (sec)")
        latency      = flag.Bool("latency", true, "Measure latency (read response)")
        readTimeout  = flag.Int("read-timeout", 2000, "Read timeout (ms) for latency measurement")
        maxReconnect = flag.Int("reconnect", 3, "Max reconnect attempts per connection")
        exportCSV    = flag.String("csv", "", "Export logs to CSV file (optional)")
        exportJSON   = flag.String("json", "", "Export logs to JSON file (optional)")
        useAllCPU    = flag.Bool("allcpu", true, "Use all CPU cores (multi-threaded)")
    )
    flag.Parse()

    if *useAllCPU {
        runtime.GOMAXPROCS(runtime.NumCPU())
    }

    addr := fmt.Sprintf("%s:%d", *host, *port)

    cfg := loadtester.Config{
        Protocol:       *proto,
        Address:        addr,
        Connections:    *connections,
        Payload:        []byte(*message),
        Interval:       time.Duration(*intervalMs) * time.Millisecond,
        Duration:       time.Duration(*durationSec) * time.Second,
        MeasureLatency: *latency,
        ReadTimeout:    time.Duration(*readTimeout) * time.Millisecond,
        MaxReconnect:   *maxReconnect,
        RPSSampleWindow: time.Second,
    }

    fmt.Printf("Starting CLI load test to %s (%s) with %d connections for %ds\n",
        cfg.Address, cfg.Protocol, cfg.Connections, *durationSec)

    ctx := context.Background()

    logChan := make(chan loadtester.RequestLog, 100000)
    result := loadtester.RunSingle(ctx, cfg, logChan)

    logs := result.Logs
    for {
        select {
        case l := <-logChan:
            logs = append(logs, l)
        default:
            goto DONE
        }
    }
DONE:

    if *exportCSV != "" {
        if err := loadtester.ExportCSV(*exportCSV, logs); err != nil {
            fmt.Fprintln(os.Stderr, "CSV export error:", err)
        } else {
            fmt.Println("CSV exported to", *exportCSV)
        }
    }
    if *exportJSON != "" {
        if err := loadtester.ExportJSON(*exportJSON, logs); err != nil {
            fmt.Fprintln(os.Stderr, "JSON export error:", err)
        } else {
            fmt.Println("JSON exported to", *exportJSON)
        }
    }

    printSummary(&result)
}

func printSummary(res *loadtester.Result) {
    s := &res.Stats
    fmt.Println("=== Test Summary ===")
    fmt.Println("Connect OK   :", s.ConnectOK)
    fmt.Println("Connect Fail :", s.ConnectFail)
    fmt.Println("Send OK      :", s.SendOK)
    fmt.Println("Send Fail    :", s.SendFail)
    fmt.Println("Done Conn    :", s.DoneConn)
    fmt.Println("Bytes Sent   :", s.BytesSent)

    fmt.Println("Latency Avg  :", s.AvgLatency())
    fmt.Println("Latency Min  :", s.MinLatency())
    fmt.Println("Latency Max  :", s.MaxLatency())

    fmt.Println("RPS by second:")
    for sec, v := range s.RPS {
        fmt.Printf("  %2ds: %d\n", sec, v)
    }
}
