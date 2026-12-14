package tenderduty

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	rpchttp "github.com/tendermint/tendermint/rpc/client/http"
)

// The sticky rpc client is otherwise never re-selected while the websocket is
// alive, so a node whose HTTP api broke (while its websocket kept streaming)
// would fail every signing-info refresh and leave missed/jailed accounting
// stale for the whole outage.
func TestClientNeedsReselect(t *testing.T) {
	cc := &ChainConfig{Nodes: []*NodeConfig{
		{Url: "https://a.example"},
		{Url: "https://b.example"},
	}}
	cc.Nodes[0].down = true

	cases := []struct {
		remote string
		want   bool
	}{
		{"https://a.example", true},  // current node down, b healthy
		{"https://a.example/", true}, // trailing slash is the same endpoint
		{"https://b.example", false}, // current node healthy
		{"https://c.example", false}, // unknown endpoint (public fallback)
		{"", false},
	}
	for _, c := range cases {
		if got := cc.clientNeedsReselect(c.remote); got != c.want {
			t.Errorf("clientNeedsReselect(%q) = %v, want %v", c.remote, got, c.want)
		}
	}

	cc.Nodes[1].down = true
	if cc.clientNeedsReselect("https://a.example") {
		t.Error("must not reselect when every node is down")
	}
}

// fakeCometStatusServer answers the JSON-RPC "status" call the way a healthy
// CometBFT node does, so newRpc can resolve an endpoint without a real chain.
func fakeCometStatusServer(t *testing.T, network string) *httptest.Server {
	t.Helper()
	return fakeCometStatusServerWith(t, network, 100, false)
}

func fakeCometStatusServerWith(t *testing.T, network string, height int64, catching bool) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Method != "status" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]interface{}{
				"node_info": map[string]interface{}{"network": network},
				"sync_info": map[string]interface{}{
					"latest_block_height": fmt.Sprintf("%d", height),
					"catching_up":         catching,
				},
			},
		})
	}))
}

// A node whose HTTP api is healthy but whose websocket never emits a block must
// not keep winning the endpoint selection: otherwise the run loop reconnects to
// the same silent node every minute and the 2nd RPC is never tried.
func TestNewRpcPrefersNodeWithoutSilentWebsocket(t *testing.T) {
	silent := fakeCometStatusServer(t, "chain-1")
	defer silent.Close()
	good := fakeCometStatusServer(t, "chain-1")
	defer good.Close()
	cc := &ChainConfig{
		ChainId: "chain-1",
		Nodes: []*NodeConfig{
			{Url: silent.URL},
			{Url: good.URL},
		},
	}
	cc.Nodes[0].wsDown = true
	if err := cc.newRpc(); err != nil {
		t.Fatalf("newRpc: %s", err)
	}
	if got := cc.client.Remote(); got != good.URL {
		t.Errorf("client remote = %q, want %q (wsDown node must be skipped)", got, good.URL)
	}

	// When every endpoint is demoted the fallback must still pick one, in
	// config order, so a single silent endpoint never locks the chain out.
	cc.Nodes[0].wsDown = true
	cc.Nodes[1].wsDown = true
	if err := cc.newRpc(); err != nil {
		t.Fatalf("newRpc fallback: %s", err)
	}
	if got := cc.client.Remote(); got != silent.URL {
		t.Errorf("fallback client remote = %q, want %q", got, silent.URL)
	}
}

// A network upgrade leaves one RPC at the old height and another advancing.
// Selection must pick the highest healthy head, not the first config entry.
func TestNewRpcPicksHighestHead(t *testing.T) {
	old := fakeCometStatusServerWith(t, "chain-1", 100, false)
	defer old.Close()
	upgraded := fakeCometStatusServerWith(t, "chain-1", 150, false)
	defer upgraded.Close()
	mid := fakeCometStatusServerWith(t, "chain-1", 130, false)
	defer mid.Close()
	catching := fakeCometStatusServerWith(t, "chain-1", 200, true)
	defer catching.Close()
	cc := &ChainConfig{
		name:    "test",
		ChainId: "chain-1",
		Nodes: []*NodeConfig{
			{Url: old.URL},
			{Url: catching.URL},
			{Url: mid.URL},
			{Url: upgraded.URL},
		},
	}
	if err := cc.newRpc(); err != nil {
		t.Fatalf("newRpc: %s", err)
	}
	if got := cc.client.Remote(); got != upgraded.URL {
		t.Errorf("client remote = %q, want highest synced head %q", got, upgraded.URL)
	}
	if got := cc.activeRpc; got != upgraded.URL {
		t.Errorf("activeRpc = %q, want %q", got, upgraded.URL)
	}
	if got := cc.Nodes[0].headHeight; got != 100 {
		t.Errorf("old node headHeight = %d, want 100", got)
	}
	if got := cc.Nodes[3].headHeight; got != 150 {
		t.Errorf("upgraded node headHeight = %d, want 150", got)
	}
	if !cc.Nodes[1].down || !cc.Nodes[1].syncing {
		t.Errorf("catching-up node must be marked down+syncing, got down=%v syncing=%v", cc.Nodes[1].down, cc.Nodes[1].syncing)
	}
}

// monitorHealth must demote a healthy-but-stale active websocket endpoint when
// another synced RPC reports a higher head, cancel the old stream, and refresh
// the liveness clock from the proven chain progress.
func TestMonitorHealthSwitchesFromLaggingActiveRPC(t *testing.T) {
	old := fakeCometStatusServerWith(t, "chain-1", 100, false)
	defer old.Close()
	upgraded := fakeCometStatusServerWith(t, "chain-1", 200, false)
	defer upgraded.Close()
	client, err := rpchttp.New(old.URL, "/websocket")
	if err != nil {
		t.Fatalf("rpc client: %s", err)
	}
	cc := &ChainConfig{
		name:          "test",
		ChainId:       "chain-1",
		Nodes:         []*NodeConfig{{Url: old.URL}, {Url: upgraded.URL}},
		client:        client,
		activeRpc:     old.URL,
		lastBlockNum:  100,
		lastBlockTime: time.Now().Add(-10 * time.Minute),
	}
	switched := make(chan struct{}, 1)
	cc.wsCancel = func() {
		select {
		case switched <- struct{}{}:
		default:
		}
	}

	origInterval := cosmosHealthInterval
	cosmosHealthInterval = 10 * time.Millisecond
	t.Cleanup(func() { cosmosHealthInterval = origInterval })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		cc.monitorHealth(ctx, "test")
		close(done)
	}()
	select {
	case <-switched:
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatal("monitorHealth did not demote/cancel the lagging active RPC")
	}
	cancel()
	<-done

	cc.stateMux.RLock()
	defer cc.stateMux.RUnlock()
	if !cc.Nodes[0].wsDown {
		t.Error("lagging active RPC was not marked wsDown")
	}
	if cc.Nodes[1].wsDown {
		t.Error("upgraded RPC was wrongly marked wsDown")
	}
	if !cc.lastBlockTime.After(time.Now().Add(-time.Minute)) {
		t.Error("chain progress did not refresh lastBlockTime (false stalled alarm risk)")
	}
}

func TestMarkWsFailureOnlyWhenChainAdvances(t *testing.T) {
	cc := &ChainConfig{
		ChainId: "chain-1",
		Nodes: []*NodeConfig{
			{Url: "https://silent.example"},
			{Url: "https://good.example", headHeight: 100},
		},
		lastBlockNum: 90,
	}
	cc.markWsFailure("https://silent.example/")
	if !cc.Nodes[0].wsDown {
		t.Fatal("silent websocket was not marked wsDown")
	}
	if cc.Nodes[1].wsDown {
		t.Fatal("healthy peer websocket must not be marked")
	}
	// Idempotent: a second end of run keeps the same state.
	cc.markWsFailure("https://silent.example")
	if !cc.Nodes[0].wsDown {
		t.Fatal("wsDown flag was lost")
	}

	// Halted chain: no other node advanced past the last block we saw.
	halted := &ChainConfig{
		ChainId: "chain-1",
		Nodes: []*NodeConfig{
			{Url: "https://silent.example"},
			{Url: "https://good.example", headHeight: 90},
		},
		lastBlockNum: 90,
	}
	halted.markWsFailure("https://silent.example")
	if halted.Nodes[0].wsDown {
		t.Fatal("chain halt must not be blamed on the websocket endpoint")
	}

	// A down peer's stale head proves nothing about the chain moving.
	peerDown := &ChainConfig{
		ChainId: "chain-1",
		Nodes: []*NodeConfig{
			{Url: "https://silent.example"},
			{Url: "https://good.example", headHeight: 200, down: true},
		},
		lastBlockNum: 90,
	}
	peerDown.markWsFailure("https://silent.example")
	if peerDown.Nodes[0].wsDown {
		t.Fatal("a down peer's head must not be used as advance evidence")
	}

	// Unknown endpoints (public fallback) are ignored.
	cc.markWsFailure("https://public.example")
}

func TestClearWsDownWhenStreamDeliversBlock(t *testing.T) {
	cc := &ChainConfig{Nodes: []*NodeConfig{
		{Url: "https://a.example", wsDown: true},
		{Url: "https://b.example"},
	}}
	cc.stateMux.Lock()
	cc.clearWsDownLocked("https://a.example/")
	cc.stateMux.Unlock()
	if cc.Nodes[0].wsDown {
		t.Fatal("endpoint still wsDown after its stream delivered a block")
	}
	if cc.Nodes[1].wsDown {
		t.Fatal("clearWsDownLocked touched an unrelated node")
	}
}

func TestReselectClientSkipsDownAndCurrent(t *testing.T) {
	cc := &ChainConfig{Nodes: []*NodeConfig{
		{Url: "https://a.example"},
		{Url: "https://b.example"},
		{Url: "https://c.example"},
	}}
	cc.Nodes[1].down = true
	cur, err := rpchttp.New("https://a.example", "/websocket")
	if err != nil {
		t.Fatalf("could not create rpc client: %s", err)
	}
	cc.client = cur

	cc.reselectClient()
	if cc.client == cur {
		t.Fatal("client was not re-pointed at a healthy node")
	}
	if got := cc.client.Remote(); got != "https://c.example" {
		t.Errorf("client remote = %q, want %q", got, "https://c.example")
	}
}

func TestReselectClientPicksHighestHead(t *testing.T) {
	cc := &ChainConfig{Nodes: []*NodeConfig{
		{Url: "https://a.example", headHeight: 50},
		{Url: "https://b.example", headHeight: 200},
		{Url: "https://c.example", headHeight: 100},
	}}
	cur, err := rpchttp.New("https://a.example", "/websocket")
	if err != nil {
		t.Fatalf("could not create rpc client: %s", err)
	}
	cc.client = cur

	cc.reselectClient()
	if got := cc.client.Remote(); got != "https://b.example" {
		t.Errorf("client remote = %q, want highest head %q", got, "https://b.example")
	}
}
