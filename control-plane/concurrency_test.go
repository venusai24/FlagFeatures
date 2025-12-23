package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"
)

const baseURL = "http://localhost:8080"

func TestConcurrentUpdates(t *testing.T) {
	// 1. Setup: Create a flag
	flagKey := "concurrency-test"
	createPayload := []byte(`{
		"key": "concurrency-test",
		"default_variation": "false",
		"variations": [
			{"id": "true", "value": "on"},
			{"id": "false", "value": "off"}
		]
	}`)

	_, err := http.Post(baseURL+"/flags/create", "application/json", bytes.NewBuffer(createPayload))
	if err != nil {
		t.Fatalf("Failed to create flag: %v", err)
	}

	// 2. Fetch current version
	resp, err := http.Get(baseURL + "/flags/get?key=" + flagKey)
	if err != nil {
		t.Fatalf("Failed to GET flag: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Unexpected status code: %d", resp.StatusCode)
	}

	// ✅ DECLARE flagData
	var flagData FlagSchema
	if err := json.NewDecoder(resp.Body).Decode(&flagData); err != nil {
		t.Fatalf("Failed to decode response: %v", err)
	}

	currentVer := flagData.Version
	fmt.Printf("Initial Version: %d\n", currentVer)

	// 3. Race simulation
	var wg sync.WaitGroup
	wg.Add(2)

	results := make(chan int, 2)

	// Admin A
	go func() {
		defer wg.Done()
		status := sendUpdate(flagKey, currentVer, flagData)
		results <- status
	}()

	// Admin B
	go func() {
		defer wg.Done()
		status := sendUpdate(flagKey, currentVer, flagData)
		results <- status
	}()

	wg.Wait()
	close(results)

	// 4. Verify results
	successCount := 0
	conflictCount := 0

	for status := range results {
		if status == http.StatusOK {
			successCount++
		} else if status == http.StatusConflict {
			conflictCount++
		}
	}

	fmt.Printf(
		"\n--- Results ---\nSuccess (200): %d\nConflict (409): %d\n",
		successCount, conflictCount,
	)

	if successCount != 1 || conflictCount != 1 {
		t.Fatalf(
			"FAILED: Expected 1 success and 1 conflict, got %d success %d conflict",
			successCount, conflictCount,
		)
	}
}

func sendUpdate(key string, ver int, data FlagSchema) int {
	// Simulate think time to ensure collision
	time.Sleep(50 * time.Millisecond)

	payload := UpdateRequest{
		CurrentVersion: ver,
		FlagData:       data,
	}

	jsonBytes, err := json.Marshal(payload)
	if err != nil {
		return -1
	}

	req, err := http.NewRequest(
		"POST",
		baseURL+"/flags/update?key="+key,
		bytes.NewBuffer(jsonBytes),
	)
	if err != nil {
		return -1
	}

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return -1
	}
	defer resp.Body.Close()

	return resp.StatusCode
}
