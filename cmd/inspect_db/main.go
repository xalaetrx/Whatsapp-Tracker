package main

import (
	"database/sql"
	"fmt"
	"log"
	"os"

	_ "modernc.org/sqlite"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: inspect_db <client.db path> [targetJID]")
		return
	}

	dbPath := os.Args[1]
	targetJID := ""
	if len(os.Args) > 2 {
		targetJID = os.Args[2]
	}

	fmt.Printf("Opening DB: %s\n", dbPath)
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// Check table existence
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table' AND name='whatsmeow_message_secrets'")
	if err != nil {
		log.Fatal(err)
	}
	if !rows.Next() {
		fmt.Println("Table 'whatsmeow_message_secrets' does NOT exist.")
		return
	}
	rows.Close()
	fmt.Println("Table 'whatsmeow_message_secrets' exists.")

	// Count rows
	var count int
	err = db.QueryRow("SELECT COUNT(*) FROM whatsmeow_message_secrets").Scan(&count)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Total rows in message_secrets: %d\n", count)

	// Dump sample
	query := "SELECT chat_jid, sender_jid, message_id FROM whatsmeow_message_secrets ORDER BY rowid DESC LIMIT 10"
	if targetJID != "" {
		fmt.Printf("Searching for JID like '%s%%'\n", targetJID)
		// We'll filter in Go to be loose
		query = "SELECT chat_jid, sender_jid, message_id FROM whatsmeow_message_secrets"
	}

	rows, err = db.Query(query)
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()

	fmt.Println("\n--- Last Messages ---")
	found := 0
	for rows.Next() {
		var chat, sender, msgID string
		if err := rows.Scan(&chat, &sender, &msgID); err != nil {
			log.Fatal(err)
		}
		
		if targetJID != "" {
			if len(chat) >= len(targetJID) && chat[:len(targetJID)] == targetJID {
				fmt.Printf("MATCH: Chat=%s Sender=%s ID=%s\n", chat, sender, msgID)
				found++
			} else if len(sender) >= len(targetJID) && sender[:len(targetJID)] == targetJID {
				fmt.Printf("MATCH: Chat=%s Sender=%s ID=%s\n", chat, sender, msgID)
				found++
			}
		} else {
			fmt.Printf("Chat=%s Sender=%s ID=%s\n", chat, sender, msgID)
		}
		
		if found >= 10 {
			break
		}
	}
	
	if targetJID != "" && found == 0 {
		fmt.Println("No matches found for target JID.")
	}
}
