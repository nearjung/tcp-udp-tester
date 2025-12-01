package loadtester

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type Config struct {
	Protocol    string // "tcp" or "udp"
	Address     string // host:port
	Connections int
	Payload     []byte
	Interval    time.Duration // time between requests
	Duration    time.Duration // total test duration

	// Advanced:
	MeasureLatency bool          // if true, read response and measure RTT
	ReadTimeout    time.Duration // timeout for reading response
	MaxReconnect   int           // how many times to reconnect on error

	// For RPS calculation:
	RPSSampleWindow time.Duration // e.g. 1s
}

type Stats struct {
	ConnectOK   int64
	ConnectFail int64
	SendOK      int64
	SendFail    int64
	DoneConn    int64
	BytesSent   int64

	// latency metrics
	LatencyCount int64
	LatencyTotal int64 // nanoseconds
	LatencyMax   int64 // nanoseconds
	LatencyMin   int64 // nanoseconds (0 = unset)

	startTime time.Time

	// RPS: second index -> count
	rpsMu sync.Mutex
	RPS   map[int64]int64
}

type RequestLog struct {
	Time       time.Time     `json:"time"`
	ConnID     int           `json:"conn_id"`
	Success    bool          `json:"success"`
	Operation  string        `json:"operation"` // "connect" / "send" / "recv" / "send_recv"
	Error      string        `json:"error,omitempty"`
	Latency    time.Duration `json:"latency"`
	BytesSent  int           `json:"bytes_sent"`
	BytesRecv  int           `json:"bytes_recv"`
	ServerAddr string        `json:"server_addr"`
}

type Result struct {
	Config Config
	Stats  Stats
	Logs   []RequestLog
}

type Scenario struct {
	Name   string
	Config Config
}

func NewStats() Stats {
	return Stats{
		RPS: make(map[int64]int64),
	}
}

// RunSingle runs a single benchmark and returns Result
func RunSingle(ctx context.Context, cfg Config, logChan chan RequestLog) Result {
	var wg sync.WaitGroup
	stats := NewStats()
	stats.startTime = time.Now()

	// derive context with duration
	ctx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	for i := 0; i < cfg.Connections; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			worker(ctx, id, cfg, &stats, logChan)
		}(i)
	}

	wg.Wait()

	// collect logs if channel is buffered in caller
	var logs []RequestLog
	if logChan != nil {
		for {
			select {
			case l := <-logChan:
				logs = append(logs, l)
			default:
				goto DONE
			}
		}
	}
DONE:
	return Result{
		Config: cfg,
		Stats:  stats,
		Logs:   logs,
	}
}

// RunSuite runs multiple scenarios sequentially (auto-benchmark suite)
func RunSuite(ctx context.Context, scenarios []Scenario) []Result {
	results := make([]Result, 0, len(scenarios))
	for _, sc := range scenarios {
		logChan := make(chan RequestLog, 10000)
		res := RunSingle(ctx, sc.Config, logChan)
		results = append(results, res)
	}
	return results
}

func worker(ctx context.Context, id int, cfg Config, stats *Stats, logChan chan<- RequestLog) {
	var conn net.Conn

	connect := func() net.Conn {
		c, e := net.Dial(cfg.Protocol, cfg.Address)
		if e != nil {
			atomic.AddInt64(&stats.ConnectFail, 1)
			if logChan != nil {
				sendLog(logChan, RequestLog{
					Time:       time.Now(),
					ConnID:     id,
					Success:    false,
					Operation:  "connect",
					Error:      e.Error(),
					ServerAddr: cfg.Address,
				})
			}
			return nil
		}
		atomic.AddInt64(&stats.ConnectOK, 1)
		if logChan != nil {
			sendLog(logChan, RequestLog{
				Time:       time.Now(),
				ConnID:     id,
				Success:    true,
				Operation:  "connect",
				ServerAddr: cfg.Address,
			})
		}
		return c
	}

	conn = connect()
	if conn == nil {
		return
	}
	defer conn.Close()

	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()

	reconnects := 0

	for {
		select {
		case <-ctx.Done():
			atomic.AddInt64(&stats.DoneConn, 1)
			return
		case <-ticker.C:
			if conn == nil {
				if reconnects >= cfg.MaxReconnect {
					atomic.AddInt64(&stats.DoneConn, 1)
					return
				}
				conn = connect()
				if conn == nil {
					reconnects++
					continue
				}
			}

			start := time.Now()
			n, err := conn.Write(cfg.Payload)
			if err != nil {
				atomic.AddInt64(&stats.SendFail, 1)
				if logChan != nil {
					sendLog(logChan, RequestLog{
						Time:       time.Now(),
						ConnID:     id,
						Success:    false,
						Operation:  "send",
						Error:      err.Error(),
						ServerAddr: cfg.Address,
					})
				}
				conn.Close()
				conn = nil
				continue
			}

			atomic.AddInt64(&stats.SendOK, 1)
			atomic.AddInt64(&stats.BytesSent, int64(n))

			var totalLatency time.Duration
			var bytesRecv int

			if cfg.MeasureLatency {
				_ = conn.SetReadDeadline(time.Now().Add(cfg.ReadTimeout))
				buf := make([]byte, 4096)
				rn, rerr := conn.Read(buf)
				totalLatency = time.Since(start)
				if rerr != nil {
					if logChan != nil {
						sendLog(logChan, RequestLog{
							Time:       time.Now(),
							ConnID:     id,
							Success:    false,
							Operation:  "recv",
							Error:      rerr.Error(),
							Latency:    totalLatency,
							BytesSent:  n,
							BytesRecv:  rn,
							ServerAddr: cfg.Address,
						})
					}
				} else {
					bytesRecv = rn
					updateLatency(stats, totalLatency)
					if logChan != nil {
						sendLog(logChan, RequestLog{
							Time:       time.Now(),
							ConnID:     id,
							Success:    true,
							Operation:  "send_recv",
							Latency:    totalLatency,
							BytesSent:  n,
							BytesRecv:  rn,
							ServerAddr: cfg.Address,
						})
					}
					updateRPS(stats, start)
				}
			} else {
				totalLatency = time.Since(start)
				updateLatency(stats, totalLatency)
				updateRPS(stats, start)
				if logChan != nil {
					sendLog(logChan, RequestLog{
						Time:       time.Now(),
						ConnID:     id,
						Success:    true,
						Operation:  "send",
						Latency:    totalLatency,
						BytesSent:  n,
						BytesRecv:  bytesRecv,
						ServerAddr: cfg.Address,
					})
				}
			}
		}
	}
}

func updateLatency(s *Stats, d time.Duration) {
	ns := d.Nanoseconds()
	if ns <= 0 {
		return
	}
	atomic.AddInt64(&s.LatencyCount, 1)
	atomic.AddInt64(&s.LatencyTotal, ns)

	for {
		oldMax := atomic.LoadInt64(&s.LatencyMax)
		if ns <= oldMax {
			break
		}
		if atomic.CompareAndSwapInt64(&s.LatencyMax, oldMax, ns) {
			break
		}
	}

	for {
		oldMin := atomic.LoadInt64(&s.LatencyMin)
		if oldMin != 0 && ns >= oldMin {
			break
		}
		if atomic.CompareAndSwapInt64(&s.LatencyMin, oldMin, ns) {
			break
		}
	}
}

func updateRPS(s *Stats, t time.Time) {
	secIndex := int64(t.Sub(s.startTime).Seconds())
	s.rpsMu.Lock()
	s.RPS[secIndex]++
	s.rpsMu.Unlock()
}

func sendLog(ch chan<- RequestLog, log RequestLog) {
	select {
	case ch <- log:
	default:
	}
}

func (s *Stats) AvgLatency() time.Duration {
	cnt := atomic.LoadInt64(&s.LatencyCount)
	if cnt == 0 {
		return 0
	}
	total := atomic.LoadInt64(&s.LatencyTotal)
	return time.Duration(total / cnt)
}

func (s *Stats) MaxLatency() time.Duration {
	return time.Duration(atomic.LoadInt64(&s.LatencyMax))
}

func (s *Stats) MinLatency() time.Duration {
	return time.Duration(atomic.LoadInt64(&s.LatencyMin))
}

func ExportCSV(path string, logs []RequestLog) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	_ = w.Write([]string{"time", "conn_id", "success", "operation", "error", "latency_ms", "bytes_sent", "bytes_recv", "server_addr"})
	for _, l := range logs {
		errStr := l.Error
		latMs := fmt.Sprintf("%.3f", float64(l.Latency.Microseconds())/1000.0)
		success := "0"
		if l.Success {
			success = "1"
		}
		record := []string{
			l.Time.Format(time.RFC3339Nano),
			fmt.Sprintf("%d", l.ConnID),
			success,
			l.Operation,
			errStr,
			latMs,
			fmt.Sprintf("%d", l.BytesSent),
			fmt.Sprintf("%d", l.BytesRecv),
			l.ServerAddr,
		}
		_ = w.Write(record)
	}
	return nil
}

func ExportJSON(path string, logs []RequestLog) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(logs)
}
