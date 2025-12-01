package main

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"time"

	"tcpudp-tester/internal/loadtester"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"
)

func main() {
	// ใช้ทุก core (multi-threaded)
	runtime.GOMAXPROCS(runtime.NumCPU())

	a := app.New()
	w := a.NewWindow("TCP/UDP Load Tester")

	// --------------------
	// Widgets หลัก
	// --------------------

	// Form inputs
	protoEntry := widget.NewSelect([]string{"tcp", "udp"}, nil)
	protoEntry.SetSelected("tcp")

	hostEntry := widget.NewEntry()
	hostEntry.SetText("127.0.0.1")

	portEntry := widget.NewEntry()
	portEntry.SetText("9000")

	connEntry := widget.NewEntry()
	connEntry.SetText("100")

	msgEntry := widget.NewEntry()
	msgEntry.SetText("hello")

	intervalEntry := widget.NewEntry()
	intervalEntry.SetText("1000") // ms

	durationEntry := widget.NewEntry()
	durationEntry.SetText("30") // sec

	latencyCheck := widget.NewCheck("Measure latency (read response)", nil)
	latencyCheck.SetChecked(true)

	readTimeoutEntry := widget.NewEntry()
	readTimeoutEntry.SetText("2000") // ms

	reconnectEntry := widget.NewEntry()
	reconnectEntry.SetText("3")

	form := widget.NewForm(
		widget.NewFormItem("Protocol", protoEntry),
		widget.NewFormItem("Host", hostEntry),
		widget.NewFormItem("Port", portEntry),
		widget.NewFormItem("Connections", connEntry),
		widget.NewFormItem("Message", msgEntry),
		widget.NewFormItem("Interval (ms)", intervalEntry),
		widget.NewFormItem("Duration (sec)", durationEntry),
		widget.NewFormItem("Read timeout (ms)", readTimeoutEntry),
		widget.NewFormItem("Max reconnect", reconnectEntry),
	)

	// Labels & log panel
	statusLabel := widget.NewLabel("Idle")
	statsLabel := widget.NewLabel("")
	statsLabel.Wrapping = fyne.TextWrapWord

	rpsLabel := widget.NewLabel("RPS per second will appear here")

	logEntry := widget.NewMultiLineEntry()
	logEntry.SetPlaceHolder("Logs will appear here...")
	logEntry.Disable()
	logScroll := container.NewVScroll(logEntry)
	logScroll.SetMinSize(fyne.NewSize(400, 200))

	// --------------------
	// State
	// --------------------
	type appState struct {
		running bool
		cancel  context.CancelFunc
	}
	state := &appState{}

	// --------------------
	// ปุ่ม Start
	// --------------------
	startButton := widget.NewButton("Start", func() {
		if state.running {
			return
		}

		// parse input
		port, err := strconv.Atoi(portEntry.Text)
		if err != nil {
			statusLabel.SetText("Invalid port")
			return
		}
		conns, err := strconv.Atoi(connEntry.Text)
		if err != nil || conns <= 0 {
			statusLabel.SetText("Invalid connections")
			return
		}
		intervalMs, err := strconv.Atoi(intervalEntry.Text)
		if err != nil || intervalMs <= 0 {
			statusLabel.SetText("Invalid interval")
			return
		}
		durationSec, err := strconv.Atoi(durationEntry.Text)
		if err != nil || durationSec <= 0 {
			statusLabel.SetText("Invalid duration")
			return
		}
		readTimeoutMs, err := strconv.Atoi(readTimeoutEntry.Text)
		if err != nil || readTimeoutMs <= 0 {
			statusLabel.SetText("Invalid read timeout")
			return
		}
		maxReconnect, err := strconv.Atoi(reconnectEntry.Text)
		if err != nil || maxReconnect < 0 {
			statusLabel.SetText("Invalid max reconnect")
			return
		}

		addr := fmt.Sprintf("%s:%d", hostEntry.Text, port)
		cfg := loadtester.Config{
			Protocol:        protoEntry.Selected,
			Address:         addr,
			Connections:     conns,
			Payload:         []byte(msgEntry.Text),
			Interval:        time.Duration(intervalMs) * time.Millisecond,
			Duration:        time.Duration(durationSec) * time.Second,
			MeasureLatency:  latencyCheck.Checked,
			ReadTimeout:     time.Duration(readTimeoutMs) * time.Millisecond,
			MaxReconnect:    maxReconnect,
			RPSSampleWindow: time.Second,
		}

		// reset UI
		statusLabel.SetText("Running...")
		statsLabel.SetText("")
		rpsLabel.SetText("RPS per second will appear here")
		logEntry.SetText("")

		ctx, cancel := context.WithCancel(context.Background())
		state.cancel = cancel
		state.running = true

		// log channel (core จะส่ง RequestLog เข้ามา)
		logChan := make(chan loadtester.RequestLog, 100000)

		// run load test ใน goroutine (ไม่ block UI)
		go func() {
			res := loadtester.RunSingle(ctx, cfg, logChan)

			// รวม log ทั้งหมดจาก Result + logChan (เผื่อมีหลุดท้าย ๆ)
			logs := res.Logs
			for {
				select {
				case l := <-logChan:
					logs = append(logs, l)
				default:
					goto DONE
				}
			}
		DONE:

			// สร้างข้อความ log เฉพาะบรรทัดท้าย ๆ (กันข้อความยาวเกิน)
			logPreview := buildLogText(logs, 300)

			// สร้างข้อความสรุป stats / rps
			statsStr := formatStats(&res.Stats)
			rpsStr := formatRPSText(&res.Stats)

			// อัปเดต UI
			state.running = false
			statusLabel.SetText("Finished")
			statsLabel.SetText(statsStr)
			rpsLabel.SetText(rpsStr)
			logEntry.SetText(logPreview)
		}()
	})

	// --------------------
	// ปุ่ม Stop
	// --------------------
	stopButton := widget.NewButton("Stop", func() {
		if state.running && state.cancel != nil {
			state.cancel()
			statusLabel.SetText("Stopping...")
		}
	})

	buttons := container.NewHBox(startButton, stopButton)

	// --------------------
	// Layout รวม
	// --------------------
	content := container.NewVBox(
		widget.NewLabelWithStyle("TCP/UDP Connection Load Tester", fyne.TextAlignCenter, fyne.TextStyle{Bold: true}),
		form,
		latencyCheck,
		buttons,
		widget.NewSeparator(),
		widget.NewLabel("Status:"),
		statusLabel,
		widget.NewLabel("Stats:"),
		statsLabel,
		widget.NewLabel("RPS:"),
		rpsLabel,
		widget.NewLabel("Logs:"),
		logScroll,
	)

	w.SetContent(content)
	w.Resize(fyne.NewSize(900, 750))
	w.ShowAndRun()
}

// แปลง Stats เป็นข้อความสรุป
func formatStats(s *loadtester.Stats) string {
	return fmt.Sprintf(
		"Connect OK: %d\nConnect Fail: %d\nSend OK: %d\nSend Fail: %d\nDone Conn: %d\nBytes Sent: %d\nLatency Avg: %s\nLatency Min: %s\nLatency Max: %s",
		s.ConnectOK, s.ConnectFail, s.SendOK, s.SendFail, s.DoneConn, s.BytesSent,
		s.AvgLatency(), s.MinLatency(), s.MaxLatency(),
	)
}

// แสดงแค่บรรทัดท้าย ๆ ของ log
func buildLogText(logs []loadtester.RequestLog, maxLines int) string {
	l := len(logs)
	start := 0
	if l > maxLines {
		start = l - maxLines
	}
	out := ""
	for i := start; i < l; i++ {
		line := fmt.Sprintf("[%s] conn=%d op=%s success=%t latency=%s err=%s\n",
			logs[i].Time.Format("15:04:05.000"),
			logs[i].ConnID,
			logs[i].Operation,
			logs[i].Success,
			logs[i].Latency,
			logs[i].Error,
		)
		out += line
	}
	return out
}

// แปลง RPS map เป็น string
func formatRPSText(s *loadtester.Stats) string {
	text := "RPS per second:\n"
	for sec, val := range s.RPS {
		text += fmt.Sprintf("  %2ds: %d\n", sec, val)
	}
	return text
}
