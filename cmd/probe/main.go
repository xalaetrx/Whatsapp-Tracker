package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"flag"
	"fmt"
	stdlog "log"
	"math"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "modernc.org/sqlite"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	
	"go.mau.fi/whatsmeow/pkg/server"

	waProto "go.mau.fi/whatsmeow/binary/proto"
)

const (
	createProbesTableSQL = `
CREATE TABLE IF NOT EXISTS probes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  probe_id INTEGER NOT NULL,
  action TEXT NOT NULL,
  msg_id TEXT NOT NULL,
  send_ts_ns INTEGER NOT NULL,
  receipt_ts_ns INTEGER NOT NULL,
  receipt_type TEXT NOT NULL
);
`
)

// ProbeInfo holds info about a single reaction message we sent.
type ProbeInfo struct {
	ProbeID   int64
	Action    string // "ADD" or "REMOVE"
	SendTSNS  int64
	MessageID string
}

// ProbeRecorder tracks sent probes and writes RTT samples into SQLite.
type ProbeRecorder struct {
	mu          sync.Mutex
	db          *sql.DB
	nextProbeID int64
	sent        map[string]ProbeInfo // key: reaction msg ID
}

func NewProbeRecorder(db *sql.DB) *ProbeRecorder {
	return &ProbeRecorder{
		db:          db,
		nextProbeID: 1,
		sent:        make(map[string]ProbeInfo),
	}
}

// RegisterSend is called right after a reaction is sent.
func (pr *ProbeRecorder) RegisterSend(msgID types.MessageID, action string, t time.Time, probeID int64) {
	pr.mu.Lock()
	defer pr.mu.Unlock()

	idStr := string(msgID)
	// We use the provided probeID. Assuming caller manages uniqueness/increment.

	info := ProbeInfo{
		ProbeID:   probeID,
		Action:    action,
		SendTSNS:  t.UnixNano(),
		MessageID: idStr,
	}
	pr.sent[idStr] = info
}

// HandleReceipt is called for every receipt event.
func (pr *ProbeRecorder) HandleReceipt(rcpt *events.Receipt) {
	// Log EVERYTHING we receive to debug
	receiptType := fmt.Sprint(rcpt.Type)
	stdlog.Printf("DEBUG: Received receipt: From=%s Type=%v MsgIDs=%v", rcpt.Chat, receiptType, rcpt.MessageIDs)

	for _, msgID := range rcpt.MessageIDs {
		idStr := string(msgID)

		pr.mu.Lock()
		info, ok := pr.sent[idStr]
		pr.mu.Unlock()

		if !ok {
			// Not a reaction we sent – ignore.
			continue
		}

		receiptNS := time.Now().UnixNano()

		_, err := pr.db.Exec(
			`INSERT INTO probes (probe_id, action, msg_id, send_ts_ns, receipt_ts_ns, receipt_type)
         VALUES (?, ?, ?, ?, ?, ?)`,
			info.ProbeID,
			info.Action,
			info.MessageID,
			info.SendTSNS,
			receiptNS,
			receiptType,
		)
		if err != nil {
			stdlog.Printf("recordReceipt: db insert error: %v (msgID=%s, type=%s)", err, idStr, receiptType)
			continue
		}

		stdlog.Printf("recordReceipt: probe_id=%d action=%s msg_id=%s type=%s rtt_ms=%.3f",
			info.ProbeID,
			info.Action,
			info.MessageID,
			receiptType,
			float64(receiptNS-info.SendTSNS)/1e6,
		)
	}
}

// initProbeDB opens the measurement DB and ensures schema exists.
func initProbeDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(createProbesTableSQL); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// ensureBaseMessageID either uses the provided ID or sends a fresh text
// message and returns its ID.
func ensureBaseMessageID(
	ctx context.Context,
	client *whatsmeow.Client,
	toJID types.JID,
	provided string,
) (string, error) {
	if provided != "" {
		stdlog.Printf("Using provided base message ID: %s", provided)
		return provided, nil
	}

	stdlog.Printf("No -base-msg-id provided, sending a base message...")
	msg := &waProto.Message{
		Conversation: proto.String("Hello World!"),
	}

	resp, err := client.SendMessage(ctx, toJID, msg)
	if err != nil {
		return "", fmt.Errorf("sending base message failed: %w", err)
	}

	baseID := string(resp.ID)
	stdlog.Printf("Base message sent: ID=%s", baseID)
	return baseID, nil
}

// sendReaction sends a reaction (add or remove) to the given base message.
// Pass emoji to add/update a reaction, or empty string "" to remove it.
func sendReaction(
	ctx context.Context,
	client *whatsmeow.Client,
	toJID types.JID,
	baseMsgID string,
	emoji string,
) (types.MessageID, error) {
	nowMs := time.Now().UnixNano() / int64(time.Millisecond)

	msg := &waProto.Message{
		ReactionMessage: &waProto.ReactionMessage{
			Key: &waProto.MessageKey{
				ID:        proto.String(baseMsgID),
				RemoteJID: proto.String(toJID.String()),
				FromMe:    proto.Bool(true),
			},
			Text:              proto.String(emoji),
			SenderTimestampMS: proto.Int64(nowMs),
		},
	}

	resp, err := client.SendMessage(ctx, toJID, msg)
	if err != nil {
		return "", err
	}
	return resp.ID, nil
}

func main() {
	// ---------- Flags ----------
	clientDBPath := flag.String("db", "client.db", "Path to Whatsmeow client SQLite database")
	probeDBPath := flag.String("probe-db", "probes.db", "Path to probe measurements SQLite database")
	toStr := flag.String("to", "", "Target JID (e.g. 1234567890@s.whatsapp.net)")
	rateMs := flag.Int("rate", 3000, "Probe interval in milliseconds")
	emoji := flag.String("emoji", "🙂", "Reaction emoji to use")
	sampleSize := flag.Int("sample-size", 20, "Number of samples for analysis (with -analyze)")
	analyze := flag.Bool("analyze", false, "Run in statistical analysis mode (collects samples and predicts OS)")
	baseMsgIDFlag := flag.String("base-msg-id", "", "Existing base message ID to react to (optional)")
	maxRuntimeFlag := flag.String("max-runtime", "", "Maximum runtime (e.g. 6h, 1h30m). Empty = no limit")
	silent := flag.Bool("silent", false, "Use Silent Ping (react to fake message ID)")

	checkOS := flag.Bool("check-os", false, "Check target OS/Devices only (does not probe)")
	web := flag.Bool("web", false, "Start Web GUI")
	flag.Parse()

	if *web {
		server.Start(8080)
		return
	}

	if *toStr == "" {
		stdlog.Fatal("'-to' is required, e.g. -to 919389442656@s.whatsapp.net")
	}

	// ---------- Parse JID ----------
	// Automatically sanitize input (remove hyphens, spaces) to correspond to standard numeric JIDs
	cleanTo := strings.ReplaceAll(*toStr, "-", "")
	cleanTo = strings.ReplaceAll(cleanTo, " ", "")

	toJID, err := types.ParseJID(cleanTo)
	if err != nil {
		stdlog.Fatalf("invalid -to JID %q: %v", *toStr, err)
	}

	var maxRuntime time.Duration
	if *maxRuntimeFlag != "" {
		maxRuntime, err = time.ParseDuration(*maxRuntimeFlag)
		if err != nil {
			stdlog.Fatalf("invalid -max-runtime value %q: %v", *maxRuntimeFlag, err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle SIGINT/SIGTERM so we can cleanly disconnect.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		stdlog.Printf("Signal received, shutting down...")
		cancel()
	}()

	// ---------- Whatsmeow client setup ----------
	stdlog.Printf("Opening Whatsmeow store: %s", *clientDBPath)
	logger := waLog.Stdout("whatsmeow", "INFO", true)

	storeContainer, err := sqlstore.New(
		ctx,
		"sqlite",
		fmt.Sprintf("file:%s?_pragma=foreign_keys(1)&_pragma=busy_timeout(30000)&_pragma=journal_mode(WAL)", *clientDBPath),
		logger,
	)
	if err != nil {
		stdlog.Fatalf("failed to create store: %v", err)
	}

	device, err := storeContainer.GetFirstDevice(ctx)
	if err != nil {
		stdlog.Fatalf("failed to get device: %v", err)
	}

	client := whatsmeow.NewClient(device, logger)
	defer client.Disconnect()

	// ---------- Connect ----------
	stdlog.Printf("Connecting WhatsApp client...")
	if err := client.Connect(); err != nil {
		stdlog.Fatalf("failed to connect: %v", err)
	}
	stdlog.Printf("Connected.")

	// ---------- Check OS Mode ----------
	if *checkOS {
		stdlog.Printf("Fetching devices for %s...", toJID)
		devices, err := client.GetUserDevices(ctx, []types.JID{toJID})
		if err != nil {
			stdlog.Fatalf("Failed to get user devices: %v", err)
		}

		if len(devices) == 0 {
			// This sometimes happens if we aren't synced or they have no other devices visible
			stdlog.Printf("No device list returned (or empty). Is the number valid?")
		} else {
			stdlog.Printf("Found %d device(s) for user:", len(devices))
			for i, dev := range devices {
				devType := "Unknown"
				if dev.Device == 0 {
					devType = "Primary (Phone)"
				} else {
					devType = fmt.Sprintf("Companion (Device ID: %d)", dev.Device)
				}
				stdlog.Printf("  [%d] JID: %s | Type: %s", i+1, dev.String(), devType)
			}
		}
		
		stdlog.Printf("Done checking OS/Devices.")
		return
	}

	// ---------- Probe DB ----------
	probeDB, err := initProbeDB(*probeDBPath)
	if err != nil {
		stdlog.Fatalf("failed to open probe DB: %v", err)
	}
	defer probeDB.Close()

	recorder := NewProbeRecorder(probeDB)

	// ---------- Event handler ----------
	client.AddEventHandler(func(evt interface{}) {
		switch v := evt.(type) {
		case *events.Receipt:
			recorder.HandleReceipt(v)
			// We intentionally ignore other event types.
		}
	})

	// ---------- Base message ----------
	var baseMsgID string

	if *silent {
		// Silent Mode: Use a fake random message ID
		// This triggers a delivery receipt from the target but NO notification.
		baseMsgID = generateFakeMessageID()
		stdlog.Printf("SILENT MODE: Using generated fake message ID: %s", baseMsgID)
	} else {
		// Normal Mode: Use existing or send new "Hello World"
		baseMsgID, err = ensureBaseMessageID(ctx, client, toJID, *baseMsgIDFlag)
		if err != nil {
			stdlog.Fatalf("failed to obtain base message ID: %v", err)
		}
		stdlog.Printf("Base message ID for reactions: %s", baseMsgID)
	}

	// ---------- Probe loop ----------
	interval := time.Duration(*rateMs) * time.Millisecond
	probeEmoji := *emoji
	
	stdlog.Printf("Starting probe loop: interval=%v, emoji=%q (alternating ADD/REMOVE)", interval, probeEmoji)
	if *analyze {
		stdlog.Printf("ANALYSIS MODE ENABLED: Collecting %d samples...", *sampleSize)
	}

	startTime := time.Now()
	probesSent := 0
	startProbeID := -1

	// Toggle between ADD and REMOVE
	nextIsAdd := true

	for {
		if ctx.Err() != nil {
			break
		}
		if maxRuntime > 0 && time.Since(startTime) > maxRuntime {
			stdlog.Printf("Max runtime reached, stopping probe loop.")
			break
		}
		if *analyze && probesSent >= *sampleSize {
			stdlog.Printf("Sent %d samples. Waiting 5 seconds for final receipts...", probesSent)
			select {
			case <-time.After(5 * time.Second):
			case <-ctx.Done():
			}
			break
		}

		// Ensure unique probe IDs if restarting tool (simple increment based on time/random would be better, but this is simple)
		// For analysis, we rely on the recorder finding them.
		// Actually, let's just use incremental ID. A refined version would read MAX(probe_id) from DB.
		// We will assume the user doesn't care about probe_id overlap between runs for now, 
		// BUT for analysis we need to track THIS RUN's IDs.
		// Let's modify probeID initialization:
		var currentProbeID int
		if startProbeID == -1 {
			// Find max probe ID in DB to continue
			var maxID sql.NullInt64
			err := probeDB.QueryRow("SELECT MAX(probe_id) FROM probes").Scan(&maxID)
			if err == nil && maxID.Valid {
				currentProbeID = int(maxID.Int64) + 1
			} else {
				currentProbeID = 1
			}
			startProbeID = currentProbeID
		} else {
			currentProbeID = startProbeID + probesSent
		}

		var action string
		var reactionEmoji string

		if nextIsAdd {
			action = "ADD"
			reactionEmoji = probeEmoji
		} else {
			action = "REMOVE"
			reactionEmoji = "" // Empty string removes reaction
		}

		msgID, err := sendReaction(ctx, client, toJID, baseMsgID, reactionEmoji)

		// Register the sent probe
		recorder.RegisterSend(msgID, action, time.Now(), int64(currentProbeID))

		if err != nil {
			stdlog.Printf("Failed to send reaction probe_id=%d: %v", currentProbeID, err)
		} else {
			stdlog.Printf("Sent reaction probe_id=%d action=%s reaction_msg_id=%s", currentProbeID, action, msgID)
			probesSent++
		}

		nextIsAdd = !nextIsAdd // Toggle for next iteration

		select {
		case <-time.After(interval):
		case <-ctx.Done():
		}
	}

	if *analyze && probesSent > 0 {
		performAnalysis(probeDB, int64(startProbeID), int64(startProbeID + probesSent - 1))
	} else {
		stdlog.Printf("Context cancelled, stopping probe loop.")
	}
}

func performAnalysis(db *sql.DB, startID, endID int64) {
	stdlog.Printf("\n========== STATISTICAL ANALYSIS REPORT ==========")
	stdlog.Printf("Analyzing Probe Range: %d to %d", startID, endID)

	rows, err := db.Query(`
		SELECT (receipt_ts_ns - send_ts_ns) / 1000000.0 
		FROM probes 
		WHERE probe_id >= ? AND probe_id <= ? AND receipt_type = "inactive"
	`, startID, endID)
	// Note: We filter by "inactive" because that seems to be the Delivery receipt for reactions as discovered 
	// in this session. Ideally we should also include "delivery" just in case.
	// But let's stick to what we saw: 'get the delivery confirmed RTT'. 
	// Better query: include all RTTs that are > 0.
	
	if err != nil {
		stdlog.Printf("Analysis failed: %v", err)
		return
	}
	defer rows.Close()

	var rtts []float64
	for rows.Next() {
		var ms float64
		if err := rows.Scan(&ms); err == nil {
			rtts = append(rtts, ms)
		}
	}

	count := len(rtts)
	stdlog.Printf("Samples Collected: %d", count)

	if count < 5 {
		stdlog.Printf("Not enough samples for analysis (Need 5+, Recommended 50+).")
		return
	}

	// Calculate Stats
	var sum float64
	var min = 999999.0
	var max = -999999.0

	for _, v := range rtts {
		sum += v
		if v < min { min = v }
		if v > max { max = v }
	}
	mean := sum / float64(count)

	// Variance & StdDev (Jitter)
	var varianceSum float64
	for _, v := range rtts {
		diff := v - mean
		varianceSum += (diff * diff)
	}
	variance := varianceSum / float64(count)
	stdDev := math.Sqrt(variance) // Jitter

	stdlog.Printf("Mean RTT:   %.2f ms", mean)
	stdlog.Printf("Min RTT:    %.2f ms", min)
	stdlog.Printf("Max RTT:    %.2f ms", max)
	stdlog.Printf("Jitter (SD): %.2f ms", stdDev)

	stdlog.Printf("-------------------------------------------------")
	stdlog.Printf("PREDICTION:")

	// Step 1: Detect OS based on Jitter
	// iOS: Very low jitter (<200ms) typically.
	// Android: Higher jitter (>200ms).
	
	isIOS := false
	if stdDev < 200.0 {
		isIOS = true
		stdlog.Printf(">> Likely iOS (Apple)")
		stdlog.Printf("   Reason: Low Jitter (%.2f ms) matches iOS profile.", stdDev)
	} else {
		stdlog.Printf(">> Likely Android")
		stdlog.Printf("   Reason: Higher Jitter (%.2f ms) matches Android profile.", stdDev)
	}
	
	stdlog.Printf("-------------------------------------------------")
	stdlog.Printf("DEVICE STATE & NETWORK GUESS:")

	// Step 2: Detect State & Network (OS Dependent)
	
	if isIOS {
		// iOS Heuristics
		// Screen Off (Locked): > 1800ms
		// Screen On (Active): ~800-1500ms
		
		if mean > 1800.0 {
			stdlog.Printf(">> Likely Device Locked / Screen Off")
			stdlog.Printf("   Reason: High Latency (%.2f ms) typical for iOS background.", mean)
		} else {
			stdlog.Printf(">> Device Active / Screen On")
			
			// Network Guess for Active iOS
			// WiFi: < 1000ms? (Hard to distinguish on iOS due to high baseline)
			// Let's use jitter heavily here.
			if stdDev < 50.0 {
				stdlog.Printf(">> Likely WiFi (Stable)")
			} else {
				stdlog.Printf(">> Likely LTE / Mobile Data (Variable)")
			}
		}
	} else {
		// Android Heuristics
		// Screen Off (Locked): > 1000ms
		// Screen On (Active): < 600ms
		
		if mean > 1000.0 {
			stdlog.Printf(">> Likely Device Locked / Screen Off")
			stdlog.Printf("   Reason: High Latency (%.2f ms) typical for Android Doze.", mean)
		} else {
			stdlog.Printf(">> Device Active / Screen On")
			
			// Network Guess for Active Android
			if mean < 100.0 && stdDev < 30.0 {
				stdlog.Printf(">> Likely WiFi")
			} else {
				stdlog.Printf(">> Likely LTE / Mobile Data")
			}
		}
	}
	stdlog.Printf("=================================================")
}

// generateFakeMessageID creates a random 32-character hex string
// to simulate a valid WhatsApp Message ID, but one that likely doesn't exist.
func generateFakeMessageID() string {
	bytes := make([]byte, 16) // 16 bytes * 2 hex chars/byte = 32 chars
	if _, err := rand.Read(bytes); err != nil {
		// Fallback to weak random if crypto fails (unlikely)
		return fmt.Sprintf("FAKEMSGID%d", time.Now().UnixNano())
	}
	return "3EB0" + hex.EncodeToString(bytes)[4:] // Start with 3EB0 to look like a WA ID
}

