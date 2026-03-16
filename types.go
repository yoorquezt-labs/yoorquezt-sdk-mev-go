package yqmev

// BundleMessage represents a bundle of transactions to submit to the
// sealed-bid auction. This is the simplified SDK type — the gateway
// accepts additional fields that are set server-side.
type BundleMessage struct {
	Txs         []string `json:"txs"`          // signed transaction hex strings
	BlockNumber string   `json:"block_number"` // target block (hex), e.g. "0xba10d0"
	Chain       string   `json:"chain"`        // target chain, e.g. "ethereum"
	MinProfit   string   `json:"min_profit,omitempty"`
	Strategy    string   `json:"strategy,omitempty"` // "backrun", "frontrun", "sandwich", etc.
}

// TransactionMessage represents a single transaction for simulation or
// submission.
type TransactionMessage struct {
	RawTx string `json:"raw_tx"` // signed transaction hex
	Chain string `json:"chain"`  // target chain
}

// ProtectedTransaction represents a transaction submitted to the private
// protection pool for MEV protection.
type ProtectedTransaction struct {
	RawTx       string  `json:"raw_tx"`                  // signed transaction hex
	Chain       string  `json:"chain"`                   // target chain
	MaxSlippage float64 `json:"max_slippage,omitempty"`  // max slippage as a fraction (e.g. 0.005 = 0.5%)
	WebhookURL  string  `json:"webhook_url,omitempty"`   // URL to receive status callbacks
}
