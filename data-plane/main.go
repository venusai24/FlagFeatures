package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
)

// Helper to read environment variables with a default fallback
func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

var (
	rdb *redis.Client
	ctx = context.Background()
)

// --- Domain Models ---
type Variation struct {
	ID    string `json:"id"`
	Value string `json:"value"`
}

type Flag struct {
	Key              string      `json:"key"`
	State            string      `json:"state"`
	Variations       []Variation `json:"variations"`
	DefaultVariation string      `json:"default_variation"`
	Version          int         `json:"version"`
}

type EvaluationRequest struct {
	FlagKey string `json:"flag_key"`
	// Context map[string]interface{} `json:"context"` // For future targeting rules
}

type EvaluationResponse struct {
	Value   string `json:"value"`
	Reason  string `json:"reason"`
	Version int    `json:"version"`
}

// --- Main System ---
func main() {
	// 1. Dynamic Configuration (Environment Variables)
	// This allows the code to run locally (defaults) AND inside Docker (overrides)
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")
	natsURL := getEnv("NATS_URL", nats.DefaultURL)
	port := getEnv("PORT", "9090")

	// 2. Connect to Redis
	log.Printf("🔌 Connecting to Redis at %s...", redisAddr)
	rdb = redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	// Ping to verify connection (optional, but good for logs)
	if _, err := rdb.Ping(ctx).Result(); err != nil {
		log.Printf("⚠️ Warning: Initial Redis connection failed: %v", err)
	} else {
		log.Println("✅ Connected to Redis")
	}

	// 3. Connect to NATS (Event Bus)
	log.Printf("🔌 Connecting to NATS at %s...", natsURL)
	nc, err := nats.Connect(natsURL)
	if err != nil {
		// In a real system, we might retry or fail hard. 
		// For this demo, we log and proceed (updates won't work, but reads might).
		log.Printf("❌ NATS connection failed: %v", err)
	} else {
		log.Println("✅ Connected to NATS")
		
		// Subscribe with JITTER logic to prevent Cache Storms
		nc.Subscribe("flag_updates", func(m *nats.Msg) {
			flagKey := string(m.Data)
			
			// Wait 0-500ms before hitting the Control Plane
			delay := time.Duration(rand.Intn(500)) * time.Millisecond
			time.Sleep(delay)

			log.Printf("⚡ [Event] Received update for: %s (delayed %v)", flagKey, delay)
			refreshCache(flagKey)
		})
	}

	// 4. Start HTTP Server
	http.HandleFunc("/evaluate", evaluateHandler)
	log.Printf("🚀 Data Plane running on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

// --- Handlers ---

func evaluateHandler(w http.ResponseWriter, r *http.Request) {
	// Parse Request
	var req EvaluationRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid Request", http.StatusBadRequest)
		return
	}

	// STEP 1: Check Cache (Fast Path)
	flagJSON, err := rdb.Get(ctx, "flag:"+req.FlagKey).Result()

	// FAIL-OPEN LOGIC:
	// If Redis returns ANY error (Miss or Connection Refused), we try to fetch from Control Plane.
	// We do NOT return 500 Error.
	if err != nil {
		log.Printf("⚠️ Cache unavailable for %s (Err: %v). Fetching from Source...", req.FlagKey, err)
		
		// Attempt to fetch from Control Plane
		flagJSON = refreshCache(req.FlagKey)
		
		// If Control Plane is ALSO down, we truly fail
		if flagJSON == "" {
			http.Error(w, "Service Unavailable: Cache and Control Plane down", http.StatusServiceUnavailable)
			return
		}
	}

	// STEP 2: Evaluate Flag
	var flag Flag
	if err := json.Unmarshal([]byte(flagJSON), &flag); err != nil {
		http.Error(w, "Data Corruption", http.StatusInternalServerError)
		return
	}

	// Simple Evaluation (Just return Default for now)
	// In a real system, you'd check User ID % 100 vs Rollout Rules here.
	resp := EvaluationResponse{
		Value:   flag.DefaultVariation,
		Reason:  "Default (No rules matched)",
		Version: flag.Version,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// refreshCache fetches the latest flag definition from the Control Plane and updates Redis.
// Returns the raw JSON string so the caller can use it immediately.
func refreshCache(key string) string {
	controlPlaneURL := getEnv("CONTROL_PLANE_URL", "http://localhost:8080")

	// Call Control Plane
	resp, err := http.Get(fmt.Sprintf("%s/flags/get?key=%s", controlPlaneURL, key))
	if err != nil {
		log.Printf("❌ Failed to contact Control Plane: %v", err)
		return ""
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		log.Printf("❌ Control Plane returned %d", resp.StatusCode)
		return ""
	}

	// Parse Response
	var flag Flag
	if err := json.NewDecoder(resp.Body).Decode(&flag); err != nil {
		log.Printf("❌ Failed to decode Control Plane response: %v", err)
		return ""
	}

	// Re-Serialize for Cache
	data, _ := json.Marshal(flag)

	// Update Redis (TTL: 10 Minutes)
	// Even if Redis is down, this won't crash the app; it just logs an error.
	err = rdb.Set(ctx, "flag:"+key, data, 10*time.Minute).Err()
	if err != nil {
		log.Printf("⚠️ Failed to update Redis: %v", err)
	} else {
		log.Printf("💾 Cache Updated: %s (v%d)", key, flag.Version)
	}

	return string(data)
}