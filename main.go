package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	kiteconnect "github.com/zerodha/gokiteconnect/v4"
	kitemodels "github.com/zerodha/gokiteconnect/v4/models"
	kiteticker "github.com/zerodha/gokiteconnect/v4/ticker"
)

// TickerManager manages WebSocket connections and subscriptions
type TickerManager struct {
	ticker          *kiteticker.Ticker
	subscribedInsts map[uint32]bool
	mu              sync.RWMutex
	apiKey          string
	accessToken     string
}

// NewTickerManager creates a new TickerManager instance
func NewTickerManager(apiKey, accessToken string) *TickerManager {
	return &TickerManager{
		subscribedInsts: make(map[uint32]bool),
		apiKey:          apiKey,
		accessToken:     accessToken,
	}
}

// Connect establishes the WebSocket connection
func (tm *TickerManager) Connect() error {
	tm.ticker = kiteticker.New(tm.apiKey, tm.accessToken)

	// Set up callbacks
	tm.ticker.OnError(tm.onError)
	tm.ticker.OnClose(tm.onClose)
	tm.ticker.OnConnect(tm.onConnect)
	tm.ticker.OnReconnect(tm.onReconnect)
	tm.ticker.OnNoReconnect(tm.onNoReconnect)
	tm.ticker.OnTick(tm.onTick)
	tm.ticker.OnOrderUpdate(tm.onOrderUpdate)

	// Start the connection
	go tm.ticker.Serve()

	return nil
}

// Subscribe adds new instrument tokens to the subscription list
func (tm *TickerManager) Subscribe(tokens []uint32) error {
	if tm.ticker == nil {
		return fmt.Errorf("ticker not connected")
	}

	tm.mu.Lock()
	defer tm.mu.Unlock()

	// Filter out already subscribed tokens
	newTokens := make([]uint32, 0)
	for _, token := range tokens {
		if !tm.subscribedInsts[token] {
			newTokens = append(newTokens, token)
			tm.subscribedInsts[token] = true
		}
	}

	if len(newTokens) == 0 {
		log.Println("All tokens already subscribed")
		return nil
	}

	// Subscribe to new tokens
	if err := tm.ticker.Subscribe(newTokens); err != nil {
		return fmt.Errorf("failed to subscribe: %w", err)
	}

	// Set mode to full for detailed tick data
	if err := tm.ticker.SetMode(kiteticker.ModeFull, newTokens); err != nil {
		return fmt.Errorf("failed to set mode: %w", err)
	}

	log.Printf("Subscribed to %d new instruments: %v", len(newTokens), newTokens)
	return nil
}

// Unsubscribe removes instrument tokens from the subscription list
func (tm *TickerManager) Unsubscribe(tokens []uint32) error {
	if tm.ticker == nil {
		return fmt.Errorf("ticker not connected")
	}

	tm.mu.Lock()
	defer tm.mu.Unlock()

	validTokens := make([]uint32, 0)
	for _, token := range tokens {
		if tm.subscribedInsts[token] {
			validTokens = append(validTokens, token)
			delete(tm.subscribedInsts, token)
		}
	}

	if len(validTokens) == 0 {
		log.Println("No valid tokens to unsubscribe")
		return nil
	}

	if err := tm.ticker.Unsubscribe(validTokens); err != nil {
		return fmt.Errorf("failed to unsubscribe: %w", err)
	}

	log.Printf("Unsubscribed from %d instruments: %v", len(validTokens), validTokens)
	return nil
}

// GetSubscribedInstruments returns a list of currently subscribed instruments
func (tm *TickerManager) GetSubscribedInstruments() []uint32 {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	tokens := make([]uint32, 0, len(tm.subscribedInsts))
	for token := range tm.subscribedInsts {
		tokens = append(tokens, token)
	}
	return tokens
}

// Close closes the WebSocket connection
func (tm *TickerManager) Close() {
	if tm.ticker != nil {
		tm.ticker.Close()
	}
}

// Callback handlers
func (tm *TickerManager) onError(err error) {
	log.Printf("ERROR: %v", err)
}

func (tm *TickerManager) onClose(code int, reason string) {
	log.Printf("Connection closed: code=%d, reason=%s", code, reason)
}

func (tm *TickerManager) onConnect() {
	log.Println("Connected to Kite WebSocket")

	// Resubscribe to previously subscribed instruments
	tm.mu.RLock()
	tokens := make([]uint32, 0, len(tm.subscribedInsts))
	for token := range tm.subscribedInsts {
		tokens = append(tokens, token)
	}
	tm.mu.RUnlock()

	if len(tokens) > 0 {
		if err := tm.ticker.Subscribe(tokens); err != nil {
			log.Printf("Failed to resubscribe: %v", err)
			return
		}
		if err := tm.ticker.SetMode(kiteticker.ModeFull, tokens); err != nil {
			log.Printf("Failed to set mode: %v", err)
		}
		log.Printf("Resubscribed to %d instruments", len(tokens))
	}
}

func (tm *TickerManager) onReconnect(attempt int, delay time.Duration) {
	log.Printf("Reconnecting... attempt=%d, delay=%v", attempt, delay)
}

func (tm *TickerManager) onNoReconnect(attempt int) {
	log.Printf("Max reconnection attempts reached: %d", attempt)
}

func (tm *TickerManager) onTick(tick kitemodels.Tick) {
	log.Printf("TICK | Token: %d | LTP: %.2f | Volume: %d | Open: %.2f | High: %.2f | Low: %.2f | Close: %.2f | Timestamp: %v",
		tick.InstrumentToken,
		tick.LastPrice,
		tick.VolumeTraded,
		tick.OHLC.Open,
		tick.OHLC.High,
		tick.OHLC.Low,
		tick.OHLC.Close,
		tick.Timestamp.Time,
	)
}

func (tm *TickerManager) onOrderUpdate(order kiteconnect.Order) {
	log.Printf("ORDER UPDATE | ID: %s | Status: %s | Symbol: %s",
		order.OrderID,
		order.Status,
		order.TradingSymbol,
	)
}

func main() {
	// Configure logging
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)

	// Get credentials from environment variables
	apiKey := os.Getenv("KITE_API_KEY")
	accessToken := os.Getenv("KITE_ACCESS_TOKEN")

	if apiKey == "" || accessToken == "" {
		log.Fatal("Please set KITE_API_KEY and KITE_ACCESS_TOKEN environment variables")
	}

	// Create ticker manager
	tm := NewTickerManager(apiKey, accessToken)

	// Connect to WebSocket
	if err := tm.Connect(); err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}

	// Wait a moment for connection to establish
	time.Sleep(2 * time.Second)

	// Subscribe to some default instruments (example: NIFTY 50, RELIANCE, TCS)
	// You can find instrument tokens from Kite Instruments API
	defaultTokens := []uint32{
		256265,  // NIFTY 50
		738561,  // RELIANCE
		2953217, // TCS
	}
	if err := tm.Subscribe(defaultTokens); err != nil {
		log.Printf("Failed to subscribe to default tokens: %v", err)
	}

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start interactive command handler in a goroutine
	go handleCommands(tm)

	fmt.Println("\n=== Kite Ticker Running ===")
	fmt.Println("Commands:")
	fmt.Println("  subscribe <token1> <token2> ...  - Subscribe to instruments")
	fmt.Println("  unsubscribe <token1> <token2> ... - Unsubscribe from instruments")
	fmt.Println("  list                              - List subscribed instruments")
	fmt.Println("  quit                              - Exit the application")
	fmt.Println("=============================\n")

	// Wait for shutdown signal
	<-sigChan
	log.Println("Shutting down...")
	tm.Close()
}

func handleCommands(tm *TickerManager) {
	scanner := bufio.NewScanner(os.Stdin)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		parts := strings.Fields(line)
		cmd := strings.ToLower(parts[0])

		switch cmd {
		case "subscribe", "sub":
			if len(parts) < 2 {
				fmt.Println("Usage: subscribe <token1> <token2> ...")
				continue
			}
			tokens := parseTokens(parts[1:])
			if len(tokens) > 0 {
				if err := tm.Subscribe(tokens); err != nil {
					log.Printf("Subscribe error: %v", err)
				}
			}

		case "unsubscribe", "unsub":
			if len(parts) < 2 {
				fmt.Println("Usage: unsubscribe <token1> <token2> ...")
				continue
			}
			tokens := parseTokens(parts[1:])
			if len(tokens) > 0 {
				if err := tm.Unsubscribe(tokens); err != nil {
					log.Printf("Unsubscribe error: %v", err)
				}
			}

		case "list", "ls":
			instruments := tm.GetSubscribedInstruments()
			fmt.Printf("Subscribed instruments (%d): %v\n", len(instruments), instruments)

		case "quit", "exit", "q":
			fmt.Println("Exiting...")
			os.Exit(0)

		default:
			fmt.Printf("Unknown command: %s\n", cmd)
			fmt.Println("Available commands: subscribe, unsubscribe, list, quit")
		}
	}
}

func parseTokens(args []string) []uint32 {
	tokens := make([]uint32, 0, len(args))
	for _, arg := range args {
		token, err := strconv.ParseUint(arg, 10, 32)
		if err != nil {
			log.Printf("Invalid token '%s': %v", arg, err)
			continue
		}
		tokens = append(tokens, uint32(token))
	}
	return tokens
}
