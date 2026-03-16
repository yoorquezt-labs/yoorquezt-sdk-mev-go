# yoorquezt-sdk-mev-go

Standalone Go SDK for the yoorquezt MEV gateway. Connects over WebSocket using JSON-RPC 2.0 and provides typed methods for bundle submission, transaction protection, subscriptions, and more.

## Install

```bash
go get github.com/yoorquezt-labs/yoorquezt-sdk-mev-go
```

## Quick Start

### Connecting to the Gateway

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    yqmev "github.com/yoorquezt-labs/yoorquezt-sdk-mev-go"
)

func main() {
    client, err := yqmev.Dial(yqmev.Config{
        GatewayURL: "ws://localhost:9099/ws",
        APIKey:     "your-api-key",
    })
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    // Check health
    health, err := client.Health(ctx)
    if err != nil {
        log.Fatal(err)
    }
    fmt.Println("Gateway health:", string(health))
}
```

### Sending a Protected Transaction

```go
ctx := context.Background()

result, err := client.ProtectTx(ctx, yqmev.ProtectedTransaction{
    RawTx:       "0x02f87001...",
    Chain:       "ethereum",
    MaxSlippage: 0.005, // 0.5%
    WebhookURL:  "https://example.com/hook",
})
if err != nil {
    log.Fatal(err)
}
fmt.Println("Protection result:", result)

// Check status later
status, err := client.GetProtectStatus(ctx, "tx-id-here")
if err != nil {
    log.Fatal(err)
}
fmt.Println("Status:", string(status))
```

### Subscribing to Auction Events

```go
ctx := context.Background()

subID, events, err := client.Subscribe(ctx, yqmev.TopicAuction)
if err != nil {
    log.Fatal(err)
}
defer client.Unsubscribe(ctx, subID)

// Process events
for evt := range events {
    fmt.Println("Auction event:", string(evt))
}
```

### Sending a Bundle

```go
ctx := context.Background()

result, err := client.SendBundle(ctx, yqmev.BundleMessage{
    Txs:         []string{"0xsigned_tx_1...", "0xsigned_tx_2..."},
    BlockNumber: "0xba10d0",
    Chain:       "ethereum",
    MinProfit:   "1000000000000000", // 0.001 ETH in wei
    Strategy:    "backrun",
})
if err != nil {
    log.Fatal(err)
}
fmt.Println("Bundle ID:", result["bundle_id"])
```

## Available Methods

| Method | Description |
|---|---|
| `SendBundle` | Submit a bundle to the sealed-bid auction |
| `GetBundle` | Retrieve a bundle by ID |
| `GetAuction` | Get current auction pool state |
| `SimulateBundle` | Simulate a bundle without submitting |
| `SimulateTx` | Simulate a single transaction |
| `ProtectTx` | Submit a transaction for MEV protection |
| `GetProtectStatus` | Check protection status |
| `SubmitIntent` | Submit an intent for solver resolution |
| `GetIntent` | Retrieve an intent by ID |
| `Subscribe` | Subscribe to real-time events |
| `Unsubscribe` | Cancel a subscription |
| `Health` | Check gateway health |
| `ListBundles` | List stored bundle summaries |
| `ListBlocks` | List stored block summaries |
| `RelayRegister` | Register a relay |
| `RelayList` | List registered relays |
| `RelayStats` | Get relay statistics |
| `OrderflowSummary` | Get orderflow payment stats |

## Subscription Topics

- `auction` -- bundle submission and block building events
- `mempool` -- new transactions
- `blocks` -- new blocks built
- `protect` -- protection status changes
- `intents` -- intent lifecycle events

## License

Proprietary. Copyright yoorquezt labs.
