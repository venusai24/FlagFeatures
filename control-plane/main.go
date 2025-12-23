package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	_ "github.com/mattn/go-sqlite3"
	"github.com/nats-io/nats.go"
)

// --- 1. Domain Models ---

type Variation struct {
	ID    string `json:"id"`
	Value string `json:"value"`
}

type RolloutRule struct {
	BucketBy           string         `json:"bucket_by"` // e.g., "user_id"
	RolloutPercentages map[string]int `json:"rollout_percentages"`
}

type FlagSchema struct {
	Key              string        `json:"key"`
	State            string        `json:"state"` // "ACTIVE", "INACTIVE"
	Variations       []Variation   `json:"variations"`
	DefaultVariation string        `json:"default_variation"`
	Rules            []RolloutRule `json:"rules"`
	Version          int           `json:"version"` // Monotonic versioning
}

// UpdateRequest requires the client to know the version they are modifying
type UpdateRequest struct {
	CurrentVersion int        `json:"current_version"`
	FlagData       FlagSchema `json:"flag_data"`
}

// --- 2. Database & Event Bus Setup ---

var (
	db *sql.DB
	nc *nats.Conn
)

func initSystem() {
	var err error

	// A. Connect to NATS (The Propagation Bus)
	nc, err = nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatalf("Error connecting to NATS: %v", err)
	}
	log.Println("Connected to NATS")

	// B. Connect to SQLite (The Source of Truth)
	db, err = sql.Open("sqlite3", "./flags.db")
	if err != nil {
		log.Fatal(err)
	}

	// Create Table
	query := `
	CREATE TABLE IF NOT EXISTS flags (
		key TEXT PRIMARY KEY,
		version INTEGER DEFAULT 1,
		data TEXT NOT NULL
	);`
	if _, err := db.Exec(query); err != nil {
		log.Fatal(err)
	}
}

// --- 3. Core Logic: Strong Writes ---

func createFlagHandler(w http.ResponseWriter, r *http.Request) {
	var flag FlagSchema
	if err := json.NewDecoder(r.Body).Decode(&flag); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Set initial version
	flag.Version = 1
	flagJSON, _ := json.Marshal(flag)

	// Transaction: Strict INSERT
	tx, err := db.Begin()
	if err != nil {
		http.Error(w, "DB Error", http.StatusInternalServerError)
		return
	}

	_, err = tx.Exec("INSERT INTO flags (key, version, data) VALUES (?, ?, ?)", flag.Key, 1, flagJSON)
	if err != nil {
		tx.Rollback()
		http.Error(w, "Flag already exists", http.StatusConflict) // 409
		return
	}

	if err := tx.Commit(); err != nil {
		http.Error(w, "Commit failed", http.StatusInternalServerError)
		return
	}

	// Publish Event AFTER Commit (At-least-once delivery logic)
	nc.Publish("flag_updates", []byte(flag.Key))

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]interface{}{"status": "created", "version": 1})
}

func updateFlagHandler(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	var req UpdateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Prepare new data
	req.FlagData.Key = key
	req.FlagData.Version = req.CurrentVersion + 1 // Monotonic increment
	newJSON, _ := json.Marshal(req.FlagData)

	// --- THE INTERVIEW GOLD: Optimistic Locking ---
	// We only update IF the version in DB matches what the user sent.
	// If User A and User B both send version 5:
	// 1. User A hits DB. Version is 5. Update to 6. Success.
	// 2. User B hits DB. Version is now 6. WHERE version=5 fails. 0 Rows Affected.
	res, err := db.Exec(
		"UPDATE flags SET data = ?, version = version + 1 WHERE key = ? AND version = ?",
		newJSON, key, req.CurrentVersion,
	)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	rowsAffected, _ := res.RowsAffected()
	if rowsAffected == 0 {
		// This is the "No Split Brain" guarantee
		http.Error(w, "Conflict: Stale version. Please fetch latest.", http.StatusConflict)
		return
	}

	// Publish Update Event
	nc.Publish("flag_updates", []byte(key))
	log.Printf("Updated flag %s to v%d", key, req.FlagData.Version)

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{"status": "updated", "new_version": req.FlagData.Version})
}

func getFlagHandler(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	var version int
	var data string
	
	err := db.QueryRow("SELECT version, data FROM flags WHERE key = ?", key).Scan(&version, &data)
	if err != nil {
		http.Error(w, "Flag not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(data))
}

func main() {
	initSystem()
	http.HandleFunc("/flags/create", createFlagHandler) // POST
	http.HandleFunc("/flags/update", updateFlagHandler) // POST (acting as PUT)
	http.HandleFunc("/flags/get", getFlagHandler)       // GET

	fmt.Println("Control Plane running on :8080...")
	log.Fatal(http.ListenAndServe(":8080", nil))
}