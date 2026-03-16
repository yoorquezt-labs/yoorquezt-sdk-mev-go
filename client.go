package yqmev

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
)

// Client connects to the MEV gateway WebSocket and provides a typed API
// for all JSON-RPC methods. It supports concurrent calls, subscriptions,
// and context-based cancellation.
type Client struct {
	conn      *websocket.Conn
	mu        sync.Mutex                  // protects writes and pending map
	nextID    int64                       // atomic counter for request IDs
	pending   map[int64]chan *Response     // in-flight requests
	subs           map[string]chan json.RawMessage  // subID -> event channel
	pendingSubs    map[int64]chan json.RawMessage   // pre-registered sub channels awaiting ID
	nextSubPending int64                           // atomic counter for pending sub IDs
	subsMu         sync.RWMutex
	done      chan struct{}
	closeOnce sync.Once
}

// Config holds connection parameters for the MEV gateway.
type Config struct {
	GatewayURL string // WebSocket URL, e.g. "ws://localhost:9099/ws"
	APIKey     string // bearer token for authentication (optional)
}

// Dial connects to the MEV gateway WebSocket endpoint and starts the
// background read loop that dispatches responses and subscription events.
func Dial(cfg Config) (*Client, error) {
	header := http.Header{}
	if cfg.APIKey != "" {
		header.Set("Authorization", "Bearer "+cfg.APIKey)
	}

	conn, _, err := websocket.DefaultDialer.Dial(cfg.GatewayURL, header)
	if err != nil {
		return nil, fmt.Errorf("dial gateway: %w", err)
	}

	c := &Client{
		conn:    conn,
		pending: make(map[int64]chan *Response),
		subs:    make(map[string]chan json.RawMessage),
		done:    make(chan struct{}),
	}

	go c.readLoop()
	return c, nil
}

// Close gracefully shuts down the client, cancelling all pending requests
// and closing subscription channels.
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		close(c.done)

		// Send a WebSocket close frame.
		_ = c.conn.WriteMessage(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
		)

		err = c.conn.Close()

		// Drain pending requests.
		c.mu.Lock()
		for id, ch := range c.pending {
			close(ch)
			delete(c.pending, id)
		}
		c.mu.Unlock()

		// Close subscription channels.
		c.subsMu.Lock()
		for id, ch := range c.subs {
			close(ch)
			delete(c.subs, id)
		}
		c.subsMu.Unlock()
	})
	return err
}

// ---------------------------------------------------------------------------
// Core bundle operations
// ---------------------------------------------------------------------------

// SendBundle submits a bundle to the sealed-bid auction.
func (c *Client) SendBundle(ctx context.Context, bundle BundleMessage) (map[string]interface{}, error) {
	raw, err := c.Call(ctx, MethodSendBundle, bundle)
	if err != nil {
		return nil, err
	}
	var out map[string]interface{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode result: %w", err)
	}
	return out, nil
}

// GetBundle retrieves a bundle by ID.
func (c *Client) GetBundle(ctx context.Context, bundleID string) (json.RawMessage, error) {
	return c.Call(ctx, MethodGetBundle, map[string]string{"bundle_id": bundleID})
}

// GetAuction returns the current auction pool state.
func (c *Client) GetAuction(ctx context.Context) (json.RawMessage, error) {
	return c.Call(ctx, MethodGetAuction, nil)
}

// SimulateBundle simulates a bundle without submitting it.
func (c *Client) SimulateBundle(ctx context.Context, bundle BundleMessage) (json.RawMessage, error) {
	return c.Call(ctx, MethodSimulateBundle, bundle)
}

// SimulateTx simulates a single transaction.
func (c *Client) SimulateTx(ctx context.Context, tx TransactionMessage) (json.RawMessage, error) {
	return c.Call(ctx, MethodSimulateTx, tx)
}

// ---------------------------------------------------------------------------
// Protected transactions
// ---------------------------------------------------------------------------

// ProtectTx submits a transaction to the private protection pool.
func (c *Client) ProtectTx(ctx context.Context, tx ProtectedTransaction) (map[string]interface{}, error) {
	raw, err := c.Call(ctx, MethodProtectTx, tx)
	if err != nil {
		return nil, err
	}
	var out map[string]interface{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode result: %w", err)
	}
	return out, nil
}

// GetProtectStatus returns the protection status for a transaction.
func (c *Client) GetProtectStatus(ctx context.Context, txID string) (json.RawMessage, error) {
	return c.Call(ctx, MethodGetProtectStatus, map[string]string{"tx_id": txID})
}

// ---------------------------------------------------------------------------
// Intents
// ---------------------------------------------------------------------------

// SubmitIntent submits an intent for solver resolution.
func (c *Client) SubmitIntent(ctx context.Context, intent map[string]interface{}) (map[string]interface{}, error) {
	raw, err := c.Call(ctx, MethodSubmitIntent, intent)
	if err != nil {
		return nil, err
	}
	var out map[string]interface{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode result: %w", err)
	}
	return out, nil
}

// GetIntent retrieves an intent by ID.
func (c *Client) GetIntent(ctx context.Context, intentID string) (json.RawMessage, error) {
	return c.Call(ctx, MethodGetIntent, map[string]string{"intent_id": intentID})
}

// ---------------------------------------------------------------------------
// Relay
// ---------------------------------------------------------------------------

// RelayRegister registers a new relay in the marketplace.
func (c *Client) RelayRegister(ctx context.Context, params map[string]interface{}) (json.RawMessage, error) {
	return c.Call(ctx, MethodRelayRegister, params)
}

// RelayList returns all registered relays.
func (c *Client) RelayList(ctx context.Context) (json.RawMessage, error) {
	return c.Call(ctx, MethodRelayList, nil)
}

// RelayStats returns relay marketplace statistics.
func (c *Client) RelayStats(ctx context.Context) (json.RawMessage, error) {
	return c.Call(ctx, MethodRelayStats, nil)
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

// ListBundles returns stored bundle summaries.
func (c *Client) ListBundles(ctx context.Context) (json.RawMessage, error) {
	return c.Call(ctx, MethodListBundles, nil)
}

// ListBlocks returns stored block summaries.
func (c *Client) ListBlocks(ctx context.Context) (json.RawMessage, error) {
	return c.Call(ctx, MethodListBlocks, nil)
}

// ---------------------------------------------------------------------------
// System
// ---------------------------------------------------------------------------

// Health returns the gateway health status.
func (c *Client) Health(ctx context.Context) (json.RawMessage, error) {
	return c.Call(ctx, MethodHealth, nil)
}

// OrderflowSummary returns orderflow payment statistics.
func (c *Client) OrderflowSummary(ctx context.Context) (json.RawMessage, error) {
	return c.Call(ctx, MethodOrderflowSummary, nil)
}

// ---------------------------------------------------------------------------
// Subscriptions
// ---------------------------------------------------------------------------

// Subscribe opens a subscription to the given topic (e.g. "auction",
// "mempool", "blocks"). It returns a subscription ID and a channel that
// receives events. Close the subscription with Unsubscribe.
func (c *Client) Subscribe(ctx context.Context, topic string) (string, <-chan json.RawMessage, error) {
	// Pre-register a pending subscription so that events arriving between
	// the response dispatch and this method's return are not lost.
	ch := make(chan json.RawMessage, 64)
	pendingID := atomic.AddInt64(&c.nextSubPending, 1)

	c.subsMu.Lock()
	if c.pendingSubs == nil {
		c.pendingSubs = make(map[int64]chan json.RawMessage)
	}
	c.pendingSubs[pendingID] = ch
	c.subsMu.Unlock()

	raw, err := c.Call(ctx, MethodSubscribe, map[string]string{"topic": topic})
	if err != nil {
		c.subsMu.Lock()
		delete(c.pendingSubs, pendingID)
		c.subsMu.Unlock()
		return "", nil, err
	}

	var res struct {
		SubID string `json:"subscription"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		c.subsMu.Lock()
		delete(c.pendingSubs, pendingID)
		c.subsMu.Unlock()
		return "", nil, fmt.Errorf("decode subscription result: %w", err)
	}

	// Promote from pending to named subscription.
	c.subsMu.Lock()
	delete(c.pendingSubs, pendingID)
	c.subs[res.SubID] = ch
	c.subsMu.Unlock()

	return res.SubID, ch, nil
}

// Unsubscribe cancels a subscription and closes its channel.
func (c *Client) Unsubscribe(ctx context.Context, subID string) error {
	_, err := c.Call(ctx, MethodUnsubscribe, map[string]string{"subscription": subID})

	c.subsMu.Lock()
	if ch, ok := c.subs[subID]; ok {
		close(ch)
		delete(c.subs, subID)
	}
	c.subsMu.Unlock()

	return err
}

// ---------------------------------------------------------------------------
// Low-level call
// ---------------------------------------------------------------------------

// Call sends a JSON-RPC request and waits for the matching response. The
// context controls the deadline; if the context is cancelled the pending
// entry is cleaned up. Each call gets a unique numeric ID so multiple calls
// can be in flight concurrently.
func (c *Client) Call(ctx context.Context, method string, params interface{}) (json.RawMessage, error) {
	id := atomic.AddInt64(&c.nextID, 1)

	req, err := NewRequest(id, method, params)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}

	ch := make(chan *Response, 1)

	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()

	data, err := json.Marshal(req)
	if err != nil {
		c.removePending(id)
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	// Write under the mutex to prevent interleaved WebSocket frames.
	c.mu.Lock()
	err = c.conn.WriteMessage(websocket.TextMessage, data)
	c.mu.Unlock()
	if err != nil {
		c.removePending(id)
		return nil, fmt.Errorf("write message: %w", err)
	}

	select {
	case <-ctx.Done():
		c.removePending(id)
		return nil, ctx.Err()
	case <-c.done:
		return nil, fmt.Errorf("client closed")
	case resp, ok := <-ch:
		if !ok {
			return nil, fmt.Errorf("client closed")
		}
		if resp.Error != nil {
			return nil, resp.Error
		}
		return resp.Result, nil
	}
}

// ---------------------------------------------------------------------------
// Internal
// ---------------------------------------------------------------------------

// readLoop reads messages from the WebSocket and dispatches them to pending
// request channels or subscription channels.
func (c *Client) readLoop() {
	defer func() {
		// On read failure, signal done and clean up all waiters.
		c.closeOnce.Do(func() { close(c.done) })

		c.mu.Lock()
		for id, ch := range c.pending {
			close(ch)
			delete(c.pending, id)
		}
		c.mu.Unlock()

		c.subsMu.Lock()
		for id, ch := range c.subs {
			close(ch)
			delete(c.subs, id)
		}
		c.subsMu.Unlock()
	}()

	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}

		// Try to decode as a JSON-RPC response (has an "id" field).
		var resp Response
		if err := json.Unmarshal(data, &resp); err == nil && resp.ID != nil {
			c.dispatchResponse(&resp)
			continue
		}

		// Try to decode as a server notification (subscription event).
		var notif Notification
		if err := json.Unmarshal(data, &notif); err == nil && notif.Method != "" {
			c.dispatchNotification(&notif)
			continue
		}

		// Legacy hub events (plain JSON with "type" field) — broadcast to
		// all active subscription channels.
		c.dispatchLegacyEvent(data)
	}
}

// dispatchResponse delivers a response to the waiting caller identified by ID.
func (c *Client) dispatchResponse(resp *Response) {
	// The ID may arrive as float64 after JSON unmarshalling.
	var id int64
	switch v := resp.ID.(type) {
	case float64:
		id = int64(v)
	case int64:
		id = v
	case json.Number:
		n, _ := v.Int64()
		id = n
	default:
		return
	}

	c.mu.Lock()
	ch, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
	}
	c.mu.Unlock()

	if ok {
		ch <- resp
	}
}

// dispatchNotification routes a server-push notification to the matching
// subscription channel.
func (c *Client) dispatchNotification(notif *Notification) {
	var event SubscriptionEvent
	if err := json.Unmarshal(notif.Params, &event); err != nil {
		return
	}

	subID := event.Subscription
	if subID == "" {
		return
	}

	resultData, err := json.Marshal(event.Result)
	if err != nil {
		return
	}

	c.subsMu.RLock()
	ch, exists := c.subs[subID]
	if !exists {
		// Event arrived before Subscribe() promoted the channel — deliver
		// to all pending subscription channels so the event isn't lost.
		for _, pch := range c.pendingSubs {
			select {
			case pch <- json.RawMessage(resultData):
			default:
			}
		}
	}
	c.subsMu.RUnlock()

	if exists {
		select {
		case ch <- json.RawMessage(resultData):
		default:
			// Drop if the consumer is slow.
		}
	}
}

// dispatchLegacyEvent sends raw event data to all subscription channels.
// This handles the legacy hub broadcast format (plain JSON with "type" field).
func (c *Client) dispatchLegacyEvent(data []byte) {
	c.subsMu.RLock()
	defer c.subsMu.RUnlock()

	for _, ch := range c.subs {
		select {
		case ch <- json.RawMessage(data):
		default:
		}
	}
}

// removePending removes a pending request entry without closing its channel.
func (c *Client) removePending(id int64) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}
