package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"
)

var (
	filePath string
	interval time.Duration
)

func main() {
	flag.StringVar(&filePath, "file", "sample.log", "Path to the log file to write to")
	flag.DurationVar(&interval, "interval", 1*time.Second, "Interval between log entries")
	flag.Parse()

	if filePath == "" {
		log.Fatal("Missing required - file argument")
	}

	// Ensure file exists or create it
	f, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatalf("Failed to open log file: %v", err)
	}
	defer f.Close()

	log.Printf("Starting log generator")
	log.Printf("Writing to: %s", filePath)
	log.Printf("Interval: %v", interval)

	counter := 1

	for {
		timestamp := time.Now().Format("2006-01-02 15:04:05")
		line := fmt.Sprintf("%s INFO Generated log line #%d\n", timestamp, counter)

		_, err := f.WriteString(line)
		if err != nil {
			log.Printf("Error writing to log file: %v", err)
		}

		// Force flush
		f.Sync()

		counter++
		time.Sleep(interval)
	}
}
