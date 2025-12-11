package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/coder/websocket"
	"go.mau.fi/whatsmeow/pkg/probe"
)

// Global state for simplicity in this package
var (
	service *probe.Service
	mutex   sync.Mutex
	
	clients   = make(map[*websocket.Conn]bool)
	broadcast = make(chan string, 256)
)

// Start launches the HTTP server and blocks
func Start(port int) {
	// Start broadcaster
	go handleBroadcast()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Serve index.html from strict path or embedded?
		// User has web/public/index.html. Let's try to serve that.
		http.ServeFile(w, r, "web/public/index.html")
	})

	http.HandleFunc("/ws", wsHandler)

	addr := fmt.Sprintf(":%d", port)
	fmt.Printf("Web UI started at http://localhost%s\n", addr)
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}

func handleBroadcast() {
	for {
		msg := <-broadcast
		for client := range clients {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			err := client.Write(ctx, websocket.MessageText, []byte("LOG:"+msg))
			cancel()
			if err != nil {
				client.Close(websocket.StatusGoingAway, "write error")
				delete(clients, client)
			}
		}
	}
}

func logToWS(format string, v ...interface{}) {
	msg := fmt.Sprintf(format, v...)
	fmt.Println(msg) // Also stdout
	// Non-blocking send
	select {
	case broadcast <- msg:
	default:
		fmt.Println("WARN: Log buffer full, dropping message to WS")
	}
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.Close(websocket.StatusInternalError, "internal error")

	mutex.Lock()
	clients[c] = true
	mutex.Unlock()

	defer func() {
		mutex.Lock()
		delete(clients, c)
		mutex.Unlock()
	}()

	for {
		_, msg, err := c.Read(r.Context())
		if err != nil {
			break
		}
		handleCommand(string(msg))
	}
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
	if msgRaw == "STOP" {
		stopProbe()
		return
	}
	if msgRaw == "LOGIN" {
		loginSession()
		return
	}
	if msgRaw == "LOGOUT" {
		logoutSession()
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
		service.Stop()
		service = nil
		logToWS("Probe stopped by user.")
	}
}

func startProbe(cmd StartCommand) {
	stopProbe() // Ensure stopped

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
	
	go func() {
		if err := svc.Run(context.Background()); err != nil {
			logToWS("Probe Error: %v", err)
		} else {
			logToWS("Probe finished.")
		}
		
		mutex.Lock()
		if service == svc { // check if still same instance
			service = nil // clear if finished naturally
		}
		mutex.Unlock()
	}()
}


func loginSession() {
	stopProbe() // Ensure stopped

	mutex.Lock()
	defer mutex.Unlock()

	logToWS("Starting pairing session...")

	cfg := probe.Config{
		ClientDBPath: "client.db",
		ProbeDBPath:  "probes.db",
		LoginOnly:    true,
	}

	svc := probe.NewService(cfg, logToWS)
	service = svc
	
	go func() {
		// Run until context cancelled or stopped
		if err := svc.Run(context.Background()); err != nil {
			logToWS("Pairing Error: %v", err)
		} else {
			logToWS("Pairing session ended.")
		}
		
		mutex.Lock()
		if service == svc { // check if still same instance
			service = nil 
		}
		mutex.Unlock()
	}()
}

func logoutSession() {
	stopProbe()
	logToWS("Logging out...")
	
	// Delete client.db
	err := os.Remove("client.db")
	if err != nil {
		if os.IsNotExist(err) {
			logToWS("Already logged out (session file missing).")
		} else {
			logToWS("Error removing session: %v", err)
		}
	} else {
		logToWS("Session deleted. You can now Pair again.")
	}
}
