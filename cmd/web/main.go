package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"go.mau.fi/whatsmeow/pkg/probe"
)

// Global state
var (
	service *probe.Service
	ctx     context.Context
	cancel  context.CancelFunc
	mutex   sync.Mutex
)

// Broadcast log messages to all connected clients
var (
	clients   = make(map[*websocket.Conn]bool)
	broadcast = make(chan string)
)

func main() {
	// CLI Flags
	cliTarget := flag.String("target", "", "Target JID to probe immediately")
	cliInfinity := flag.Bool("infinity", false, "Enable infinite probing")
	_ = flag.Bool("web", true, "Start Web UI (default)") // Compatibility flag
	flag.Parse()

	// Start broadcaster
	go handleBroadcast()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "web/public/index.html")
	})

	http.HandleFunc("/ws", wsHandler)

	fmt.Println("Server started at http://localhost:8080")
	
	// If CLI flags are set, start probe automatically (wait for service init?)
	// Actually we can just wait a bit and start it.
	if *cliTarget != "" {
		go func() {
			time.Sleep(2 * time.Second) // Wait for server to be ready
			cmd := StartCommand{
				TargetJID: *cliTarget,
				Rate: 1000,
				SampleSize: 5, // Default
				Silent: true,
				Continuous: *cliInfinity,
			}
			startProbe(cmd)
			logToWS("Auto-starting probe for %s (Infinity=%v)", *cliTarget, *cliInfinity)
		}()
	}

	log.Fatal(http.ListenAndServe(":8080", nil))
}

func handleBroadcast() {
	for {
		msg := <-broadcast
		for client := range clients {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			err := client.Write(ctx, websocket.MessageText, []byte("LOG:"+msg))
			cancel()
			if err != nil {
				log.Printf("WS Error: %v", err)
				client.Close(websocket.StatusGoingAway, "write error")
				delete(clients, client)
			}
		}
	}
}

func logToWS(format string, v ...interface{}) {
	msg := fmt.Sprintf(format, v...)
	// Also print to console
	fmt.Println(msg)
	broadcast <- msg
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		log.Printf("WS accept error: %v", err)
		return
	}
	defer c.Close(websocket.StatusInternalError, "internal error")

	mutex.Lock()
	clients[c] = true
	mutex.Unlock()

	// Handle incoming messages (Commands)
	for {
		_, msg, err := c.Read(r.Context())
		if err != nil {
			break
		}

		handleCommand(string(msg))
	}

	mutex.Lock()
	delete(clients, c)
	mutex.Unlock()
}

type StartCommand struct {
	TargetJID   string `json:"target"`
	Rate        int    `json:"rate"`
	SampleSize  int    `json:"sampleSize"`
	Silent      bool   `json:"silent"`
	BaseMsgID   string `json:"baseMsgID"`
	Continuous  bool   `json:"continuous"`
	MessageBody string `json:"messageBody"`
}

func handleCommand(msgRaw string) {
	// msgRaw might be "STOP" or "START:{json}"
	if msgRaw == "STOP" {
		stopProbe()
		return
	}

	var startCmd StartCommand
	if len(msgRaw) > 6 && msgRaw[:6] == "START:" {
		jsonStr := msgRaw[6:]
		if err := json.Unmarshal([]byte(jsonStr), &startCmd); err != nil {
			logToWS("Error parsing config: %v", err)
			return
		}
		startProbe(startCmd)
	}
}

func stopProbe() {
	mutex.Lock()
	defer mutex.Unlock()
	if service != nil {
		service.Stop() // This cancels the context internal to service
		// Also cancel our top level if we had one
		service = nil
		logToWS("Probe stopped by user.")
	} else {
		logToWS("Probe is not running.")
	}
}

func startProbe(cmd StartCommand) {
	stopProbe() // Stop existing if any

	mutex.Lock()
	defer mutex.Unlock()

	logToWS("Starting probe for %s...", cmd.TargetJID)

	cfg := probe.Config{
		ClientDBPath: "client.db",
		ProbeDBPath:  "probes.db",
		TargetJID:    cmd.TargetJID,
		RateMs:       cmd.Rate,
		Emoji:        "🙂",
		SampleSize:   cmd.SampleSize,
		Analyze:      true,
		BaseMsgID:    cmd.BaseMsgID,
		Silent:       cmd.Silent,
		CheckOS:      false,
		Continuous:   cmd.Continuous,
		MessageBody:  cmd.MessageBody,
	}

	svc := probe.NewService(cfg, logToWS)
	service = svc
	
	// Run in background
	go func() {
		err := svc.Run(context.Background())
		if err != nil {
			logToWS("Probe Error: %v", err)
		} else {
			logToWS("Probe finished successfully.")
		}
		
		mutex.Lock()
		if service == svc {
			service = nil
		}
		mutex.Unlock()
	}()
}
