package tenderduty

import (
	"net/http"
	"net/http/httptest"
	"testing"

	rpchttp "github.com/tendermint/tendermint/rpc/client/http"
)

// A transient RPC failure during the minute refresh must not wipe the
// validator's identity/bonded state: the zero values returned by getVal would
// be written straight into valInfo, flipping the dashboard to "Inactive" and
// faking an inactive alarm transition.
// Prod 2026-11-30: one of two RPC nodes served Cloudflare error pages for 13
// minutes while its websocket kept streaming blocks, so Atomone-M showed
// "Inactive" the whole time.
func TestGetValInfoPreservesStateOnRPCFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "error code: 522", http.StatusBadGateway)
	}))
	defer srv.Close()

	client, err := rpchttp.New(srv.URL, "/websocket")
	if err != nil {
		t.Fatalf("could not create rpc client: %s", err)
	}
	cc := &ChainConfig{
		ChainId:    "atomone-1",
		ValAddress: "atonevaloper1fg97ymps3jsw8w7m6wtpnhn6faze070jkr9kyu",
		client:     client,
		valInfo:    &ValInfo{Moniker: "MictoNode", Bonded: true, Conspub: []byte{1, 2, 3}},
	}

	if err := cc.GetValInfo(false); err == nil {
		t.Fatal("expected an error from the failing rpc endpoint")
	}
	if !cc.valInfo.Bonded {
		t.Error("bonded state was wiped by a failed refresh")
	}
	if cc.valInfo.Moniker != "MictoNode" {
		t.Errorf("moniker = %q, want %q", cc.valInfo.Moniker, "MictoNode")
	}
}
