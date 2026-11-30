package tenderduty

import (
	"testing"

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
