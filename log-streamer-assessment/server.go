package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	defaultPollInterval = 500 * time.Millisecond
	readChunkSize       = 4096
)

var (
	filePath     string
	filesFlag    string
	initialLines int
)

// WS Handler
var upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

// Client
type Client struct {
	conn        *websocket.Conn
	send        chan string
	broadcaster *Broadcaster
}

// Broadcaster: manages client registration/unregistration and broadcasts messages.
type Broadcaster struct {
	register   chan *Client
	unregister chan *Client
	broadcast  chan string
	clients    map[*Client]bool
	mu         sync.Mutex
}

// FileWatcher (per file)
type FileWatcher struct {
	filePath    string
	interval    time.Duration
	broadcastCh chan<- string

	offset     int64
	partialBuf []byte
}

// NewBroadcaster creates a new Broadcaster instance
func NewBroadcaster() *Broadcaster {
	return &Broadcaster{
		register:   make(chan *Client),
		unregister: make(chan *Client),
		broadcast:  make(chan string, 1024),
		clients:    make(map[*Client]bool),
	}
}

// Run starts the broadcaster loop
func (b *Broadcaster) Run() {
	for {
		select {
		case c := <-b.register:
			b.mu.Lock()
			b.clients[c] = true
			b.mu.Unlock()
			log.Printf("Client registered (total: %d)", len(b.clients))

		case c := <-b.unregister:
			b.mu.Lock()
			if _, ok := b.clients[c]; ok {
				delete(b.clients, c)
				close(c.send)
				log.Printf("Client unregistered (total: %d)", len(b.clients))
			}
			b.mu.Unlock()

		case msg := <-b.broadcast:
			b.mu.Lock()
			for c := range b.clients {
				select {
				case c.send <- msg:
				default:
					log.Printf("Slow client evicted")
					delete(b.clients, c)
					close(c.send)
				}
			}
			b.mu.Unlock()
		}
	}
}

// writePump pumps messages from the broadcaster to the WebSocket connection.
func (c *Client) writePump() {
	for msg := range c.send {
		if err := c.conn.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
			break
		}
	}
	c.conn.Close()
}

// readPump reads messages from the WebSocket connection.
func (c *Client) readPump() {
	defer func() {
		c.broadcaster.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(512)
	c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		if _, _, err := c.conn.NextReader(); err != nil {
			break
		}
	}
}

// Multi file support
func resolveFiles() []string {
	if filesFlag != "" {
		parts := strings.Split(filesFlag, ",")
		var list []string
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				list = append(list, p)
			}
		}
		return list
	}
	return []string{filePath} // fallback to single file
}

// create a new FileWatcher instance
func NewFileWatcher(path string, interval time.Duration, broadcastCh chan<- string) *FileWatcher {
	return &FileWatcher{
		filePath:    path,
		interval:    interval,
		broadcastCh: broadcastCh,
		offset:      0,
	}
}

// Start begins watching the file for new lines
func (fw *FileWatcher) Start() {
	ticker := time.NewTicker(fw.interval)
	defer ticker.Stop()

	// init offset to end of file
	if info, err := os.Stat(fw.filePath); err == nil {
		fw.offset = info.Size()
	}

	for range ticker.C {
		f, err := os.Open(fw.filePath)
		if err != nil {
			fw.offset = 0
			fw.partialBuf = nil
			continue
		}

		func() {
			defer f.Close()
			info, err := f.Stat()
			if err != nil {
				return
			}

			size := info.Size()

			// file truncated
			if size < fw.offset {
				fw.offset = 0
				fw.partialBuf = nil
			}

			if size == fw.offset {
				return
			}

			// read new bytes
			buf := make([]byte, size-fw.offset)
			if _, err := f.ReadAt(buf, fw.offset); err != nil && err != io.EOF {
				return
			}
			fw.offset = size

			// prepend partial
			if len(fw.partialBuf) > 0 {
				buf = append(fw.partialBuf, buf...)
				fw.partialBuf = nil
			}

			lines := splitLinesPreservePartial(buf)
			for i, line := range lines {
				if i == len(lines)-1 && !endsWithNewline(buf) {
					fw.partialBuf = []byte(line)
					break
				}
				l := strings.TrimRight(line, "\r\n")
				if l != "" {
					// prefix with filename if multiple files
					if filesFlag != "" {
						fw.broadcastCh <- fmt.Sprintf("[%s] %s", filepath.Base(fw.filePath), l)
					} else {
						fw.broadcastCh <- l
					}
				}
			}
		}()
	}
}

// Helpers
func splitLinesPreservePartial(b []byte) []string {
	var res []string
	start := 0
	for i := 0; i < len(b); i++ {
		if b[i] == '\n' {
			res = append(res, string(b[start:i+1]))
			start = i + 1
		}
	}
	if start < len(b) {
		res = append(res, string(b[start:]))
	}
	return res
}

// checks if the byte slice ends with a newline character
func endsWithNewline(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	return b[len(b)-1] == '\n' || b[len(b)-1] == '\r'
}

// tailLastN supports multiple files
func tailLastN(path string, n int) ([]string, error) {
	if n <= 0 {
		return []string{}, nil
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}

	size := info.Size()
	if size == 0 {
		return []string{}, nil
	}

	var (
		buf       []byte
		seekPos   = size
		newlines  int
		chunkSize int64 = readChunkSize
	)

	for seekPos > 0 && newlines <= n {
		if seekPos-chunkSize < 0 {
			chunkSize = seekPos
			seekPos = 0
		} else {
			seekPos -= chunkSize
		}

		chunk := make([]byte, chunkSize)
		if _, err := f.ReadAt(chunk, seekPos); err != nil && err != io.EOF {
			return nil, err
		}

		buf = append(chunk, buf...)
		for _, c := range chunk {
			if c == '\n' {
				newlines++
			}
		}

		if seekPos == 0 && newlines <= n {
			break
		}
	}

	lines := splitLinesPreservePartial(buf)
	var clean []string
	for _, l := range lines {
		t := strings.TrimRight(l, "\r\n")
		if t != "" {
			clean = append(clean, t)
		}
	}

	if len(clean) <= n {
		return clean, nil
	}
	return clean[len(clean)-n:], nil
}

// wsHandler handles WebSocket requests from clients
func wsHandler(b *Broadcaster) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		client := &Client{
			conn:        conn,
			send:        make(chan string, 256),
			broadcaster: b,
		}
		b.register <- client

		// send initial lines for ALL files
		for _, path := range resolveFiles() {
			lines, err := tailLastN(path, initialLines)
			if err != nil {
				continue
			}
			for _, l := range lines {
				if filesFlag != "" {
					client.send <- fmt.Sprintf("[%s] %s", filepath.Base(path), l)
				} else {
					client.send <- l
				}
			}
		}

		// start pumps using goroutines
		go client.writePump()
		go client.readPump()
	}
}

// Utilities
func pathExists(p string) (bool, error) {
	_, err := os.Stat(p)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

// Main
func main() {

	port := flag.Int("port", 8080, "Port to listen on")
	flag.StringVar(&filePath, "file", "", "Path to a log file (required unless - files is used)")
	flag.StringVar(&filesFlag, "files", "", "Comma-separated list of files to tail")
	flag.IntVar(&initialLines, "lines", 10, "Initial lines to send")
	flag.Parse()

	files := resolveFiles()
	if len(files) == 0 {
		log.Fatal("No files provided. Use -file or -files")
	}

	log.Printf("Starting Real-Time Log Streamer")
	log.Printf("Files: %v", files)
	log.Printf("Initial lines: %d", initialLines)
	log.Printf("Port: %d", *port)

	// broadcaster
	b := NewBroadcaster()
	go b.Run()

	// start watchers (1 goroutine per file)
	for _, path := range files {
		if ok, _ := pathExists(path); !ok {
			log.Fatalf("File does not exist: %s", path)
		}
		w := NewFileWatcher(path, defaultPollInterval, b.broadcast)
		go w.Start()
	}

	// routes
	http.HandleFunc("/ws", wsHandler(b))
	http.Handle("/", http.FileServer(http.Dir(".")))

	addr := fmt.Sprintf(":%d", *port)
	log.Printf("Server running at http://localhost%s", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}
