package tenderduty

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	dash "github.com/MictoNode/enchanted-tenderduty/td2/dashboard"
	rpchttp "github.com/tendermint/tendermint/rpc/client/http"
)

// cosmosHeadLagTolerance is how many blocks an RPC may trail the highest reported
// head before the active websocket stream is considered stale. Nodes are probed
// concurrently, so a normal propagation difference is 0-1 blocks; a chain split
// (one RPC upgraded, the other still on the old height) grows past this quickly.
const cosmosHeadLagTolerance = 2

// cosmosHealthInterval is a var so tests can shorten the health ticker.
var cosmosHealthInterval = time.Minute

// cosmosNodeProbe is the result of one HTTP /status probe. reachable/wrongNetwork/
// catching are kept separate so health checks can use a catching-up node's height
// as chain evidence while newRpc still excludes it as a websocket source.
type cosmosNodeProbe struct {
	node         *NodeConfig
	client       *rpchttp.HTTP
	height       int64
	reachable    bool
	wrongNetwork bool
	catching     bool
	ok           bool
	syncing      bool
	msg          string
}

// probeCosmosNodes probes every configured endpoint concurrently with its own
// 10s timeout, so one hanging RPC can never starve the others. Selection uses
// the highest head among healthy synced nodes, not config order.
func probeCosmosNodes(chainName, chainId string, nodes []*NodeConfig) []cosmosNodeProbe {
	probes := make([]cosmosNodeProbe, len(nodes))
	var wg sync.WaitGroup
	for i, node := range nodes {
		wg.Add(1)
		go func(i int, node *NodeConfig) {
			defer wg.Done()
			p := cosmosNodeProbe{node: node}
			if _, err := url.Parse(node.Url); err != nil {
				p.msg = fmt.Sprintf("❌ could not parse url %s: (%s) %s", chainName, node.Url, err)
				probes[i] = p
				return
			}
			client, err := rpchttp.New(node.Url, "/websocket")
			if err != nil {
				p.msg = fmt.Sprintf("❌ could not connect client for %s: (%s) %s", chainName, node.Url, err)
				probes[i] = p
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			status, err := client.Status(ctx)
			if err != nil {
				p.msg = fmt.Sprintf("❌ could not get status for %s: (%s) %s", chainName, node.Url, err)
				probes[i] = p
				return
			}
			p.reachable = true
			p.height = status.SyncInfo.LatestBlockHeight
			p.catching = status.SyncInfo.CatchingUp
			if status.NodeInfo.Network != chainId {
				p.wrongNetwork = true
				p.msg = fmt.Sprintf("chain id %s on %s does not match, expected %s, skipping", status.NodeInfo.Network, node.Url, chainId)
				probes[i] = p
				return
			}
			if p.catching {
				p.syncing = true
				p.msg = fmt.Sprint("🐢 node is not synced, skipping ", node.Url)
				probes[i] = p
				return
			}
			p.ok = true
			p.client = client
			probes[i] = p
		}(i, node)
	}
	wg.Wait()
	return probes
}

// newRpc sets up the rpc client used for monitoring. It probes all endpoints and
// picks the healthy synced node with the highest block height (config order only
// breaks ties). A stale/lagging RPC can therefore never win over the upgraded
// one during a network upgrade. Endpoints known to have a silent websocket are
// only used when no other healthy endpoint exists.
func (cc *ChainConfig) newRpc() error {
	if cc.Type == "gnoland" {
		return cc.gnoNewRpc()
	}
	if cc.Type == "espresso" {
		return cc.espressoNewRpc()
	}
	probes := probeCosmosNodes(cc.name, cc.ChainId, cc.Nodes)
	for i := range probes {
		p := &probes[i]
		cc.stateMux.Lock()
		if p.ok {
			if p.node.down {
				p.node.lastMsg = ""
				p.node.wasDown = true
			}
			p.node.down = false
			p.node.syncing = false
			p.node.downSince = time.Unix(0, 0)
			p.node.headHeight = p.height
		} else {
			if !p.node.down {
				p.node.down = true
				p.node.downSince = time.Now()
			}
			p.node.lastMsg = p.msg
			p.node.syncing = p.syncing
		}
		cc.stateMux.Unlock()
		if p.msg != "" {
			l(p.msg)
		}
	}
	// Prefer endpoints that are not known to have a silent websocket, then fall
	// back to every healthy node. Both passes pick the highest head; the fallback
	// keeps a single silent endpoint from locking the chain out when it is the
	// only one left.
	pick := func(skipWsDown bool) *cosmosNodeProbe {
		cc.stateMux.RLock()
		defer cc.stateMux.RUnlock()
		var best *cosmosNodeProbe
		for i := range probes {
			p := &probes[i]
			if !p.ok || (skipWsDown && p.node.wsDown) {
				continue
			}
			if best == nil || p.height > best.height {
				best = p
			}
		}
		return best
	}
	best := pick(true)
	if best == nil {
		best = pick(false)
	}
	if best != nil {
		cc.stateMux.Lock()
		oldActive := cc.activeRpc
		cc.client = best.client
		cc.noNodes = false
		cc.activeRpc = best.node.Url
		cc.stateMux.Unlock()
		if oldActive != best.node.Url {
			l(fmt.Sprintf("🔌 %-12s active RPC %s (head %d)", cc.ChainId, best.node.Url, best.height))
		}
		return nil
	}
	if cc.PublicFallback {
		if u, ok := getRegistryUrl(cc.ChainId); ok {
			node := guessPublicEndpoint(u)
			l(cc.ChainId, "⛑ attemtping to use public fallback node", node)
			fp := probeCosmosNodes(cc.name, cc.ChainId, []*NodeConfig{{Url: node}})
			if fp[0].ok {
				cc.stateMux.Lock()
				oldActive := cc.activeRpc
				cc.client = fp[0].client
				cc.noNodes = false
				cc.activeRpc = node
				cc.stateMux.Unlock()
				if oldActive != node {
					l(fmt.Sprintf("🔌 %-12s active RPC %s (public fallback, head %d)", cc.ChainId, node, fp[0].height))
				}
				l(cc.ChainId, "⛑ connected to public endpoint", node)
				return nil
			}
			if fp[0].msg != "" {
				l(fp[0].msg)
			}
		} else {
			l("could not find a public endpoint for", cc.ChainId)
		}
	}
	alarms.clearAll(cc.name)
	cc.stateMux.Lock()
	cc.noNodes = true
	cc.activeRpc = ""
	cc.lastError = "no usable RPC endpoints available for " + cc.ChainId
	status := &dash.ChainStatus{
		MsgType: "status",
		Name:    cc.name,
		ChainId: cc.ChainId, Network: cc.Network,
		Nodes:        len(cc.Nodes),
		HealthyNodes: 0,
		ActiveAlerts: 1,
		Height:       0,
		LastError:    cc.lastError,
		Blocks:       append([]int(nil), cc.blocksResults...),
	}
	if cc.valInfo != nil {
		status.Moniker = cc.valInfo.Moniker
		status.Bonded = cc.valInfo.Bonded
		status.Jailed = cc.valInfo.Jailed
		status.Tombstoned = cc.valInfo.Tombstoned
		status.Missed = cc.valInfo.Missed
		status.Window = cc.valInfo.Window
	}
	cc.stateMux.Unlock()
	if td.EnableDash {
		td.updateChan <- status
	}
	return errors.New("no usable endpoints available for " + cc.ChainId)
}

// clientNeedsReselect reports whether the sticky rpc client points at a node
// that is marked down or wsDown while at least one other healthy node exists.
// The client is otherwise never re-selected while the websocket is alive, so a
// node whose HTTP api broke (while its websocket kept streaming blocks) would
// keep failing every signing-info refresh: the dashboard then flips to Inactive
// and missed/jailed accounting goes stale for the whole outage.
// Callers must hold cc.stateMux.
func (cc *ChainConfig) clientNeedsReselect(remote string) bool {
	remote = strings.TrimSuffix(remote, "/")
	if remote == "" {
		return false
	}
	clientDown, otherUp := false, false
	for _, node := range cc.Nodes {
		if strings.TrimSuffix(node.Url, "/") == remote {
			clientDown = node.down || node.wsDown
			continue
		}
		if !node.down && !node.wsDown {
			otherUp = true
		}
	}
	return clientDown && otherUp
}

// reselectClient re-points the sticky rpc client at the healthy node with the
// highest last known head (config order breaks ties), skipping the current
// endpoint. Unlike newRpc it never clears alarms or flags noNodes: the
// websocket stream may still be alive on the old node, so a failed re-point here
// must not wipe an active alarm.
func (cc *ChainConfig) reselectClient() {
	cc.stateMux.Lock()
	defer cc.stateMux.Unlock()
	cur := ""
	if cc.client != nil {
		cur = strings.TrimSuffix(cc.client.Remote(), "/")
	}
	candidates := make([]*NodeConfig, 0, len(cc.Nodes))
	for _, node := range cc.Nodes {
		if node.down || node.wsDown || strings.TrimSuffix(node.Url, "/") == cur {
			continue
		}
		candidates = append(candidates, node)
	}
	for len(candidates) > 0 {
		bestIdx := 0
		for i := 1; i < len(candidates); i++ {
			if candidates[i].headHeight > candidates[bestIdx].headHeight {
				bestIdx = i
			}
		}
		node := candidates[bestIdx]
		client, err := rpchttp.New(node.Url, "/websocket")
		if err == nil {
			cc.client = client
			return
		}
		candidates = append(candidates[:bestIdx], candidates[bestIdx+1:]...)
	}
}

// markWsFailure is called when a websocket run ends. If another healthy node's
// HTTP head has already moved past the last block this stream delivered, the
// chain is advancing and this endpoint's websocket is the broken part (its
// /status can still be fine, so monitorHealth never marks it down). Setting
// wsDown makes newRpc try a different endpoint instead of reconnecting to the
// same silent node every minute (prod 2026-12-11: a public RPC acknowledged
// the subscription but never emitted a block).
func (cc *ChainConfig) markWsFailure(remote string) {
	remote = strings.TrimSuffix(remote, "/")
	if remote == "" {
		return
	}
	cc.stateMux.Lock()
	defer cc.stateMux.Unlock()
	var target *NodeConfig
	advanced := false
	for _, node := range cc.Nodes {
		if strings.TrimSuffix(node.Url, "/") == remote {
			target = node
			continue
		}
		if !node.down && node.headHeight > cc.lastBlockNum {
			advanced = true
		}
	}
	if target == nil || !advanced || target.wsDown {
		return
	}
	target.wsDown = true
	target.lastMsg = "websocket delivered no blocks while the chain advanced"
	l(fmt.Sprintf("⚠️ %-12s websocket on %s is silent while the chain advances, trying another endpoint", cc.ChainId, target.Url))
}

// clearWsDownLocked re-admits an endpoint into newRpc selection after its
// websocket stream has actually delivered a block.
// Callers must hold cc.stateMux.
func (cc *ChainConfig) clearWsDownLocked(remote string) {
	remote = strings.TrimSuffix(remote, "/")
	for _, node := range cc.Nodes {
		if strings.TrimSuffix(node.Url, "/") == remote {
			node.wsDown = false
			return
		}
	}
}

// nodeLagCheck feeds the node-lag gauge and fires an alert when a node falls
// more than td.NodeLagAlertBlocks behind the head (0 disables alerting).
func nodeLagCheck(cc *ChainConfig, node *NodeConfig, lag int64) {
	if lag < 0 {
		lag = 0
	}
	if td.Prom {
		td.statsChan <- cc.mkUpdate(metricNodeLagSeconds, float64(lag), node.Url)
	}
	if td.NodeLagAlertBlocks > 0 && lag > int64(td.NodeLagAlertBlocks) && node.AlertIfDown {
		id := node.Url + "lag"
		td.alert(cc.name, fmt.Sprintf("RPC node %s is %d blocks behind on %s", node.Url, lag, cc.ChainId), td.NodeDownSeverity, false, &id)
	}
}

func (cc *ChainConfig) monitorHealth(ctx context.Context, chainName string) {
	if cc.Type == "gnoland" {
		cc.gnoMonitorHealth(ctx, chainName)
		return
	}
	if cc.Type == "espresso" {
		cc.espressoMonitorHealth(ctx, chainName)
		return
	}
	tick := time.NewTicker(cosmosHealthInterval)
	defer tick.Stop()
	cc.stateMux.RLock()
	clientNil := cc.client == nil
	cc.stateMux.RUnlock()
	if clientNil {
		_ = cc.newRpc()
	}

	for {
		select {
		case <-ctx.Done():
			return

		case <-tick.C:
			probes := probeCosmosNodes(cc.name, cc.ChainId, cc.Nodes)
			var headH, bestSynced int64
			var bestSyncedURL string
			for i := range probes {
				p := &probes[i]
				if !p.reachable || p.wrongNetwork {
					continue
				}
				if p.height > headH {
					headH = p.height
				}
				if !p.catching && p.height > bestSynced {
					bestSynced, bestSyncedURL = p.height, p.node.Url
				}
			}
			downNode := func(node *NodeConfig, msg string) {
				cc.stateMux.Lock()
				node.lastMsg = fmt.Sprintf("%-12s node %s is %s", chainName, node.Url, msg)
				if !node.AlertIfDown {
					// even if we aren't alerting, we want to display the status in the dashboard.
					node.down = true
					cc.stateMux.Unlock()
					return
				}
				if !node.down {
					node.down = true
					node.downSince = time.Now()
				}
				downSince := node.downSince
				lastMsg := node.lastMsg
				cc.stateMux.Unlock()
				if td.Prom {
					td.statsChan <- cc.mkUpdate(metricNodeDownSeconds, time.Since(downSince).Seconds(), node.Url)
				}
				l("⚠️ " + lastMsg)
			}
			for i := range probes {
				p := &probes[i]
				node := p.node
				switch {
				case !p.reachable:
					nodeLagCheck(cc, node, 0)
					downNode(node, "down")
				case p.wrongNetwork:
					downNode(node, "on the wrong network")
				case p.catching:
					nodeLagCheck(cc, node, headH-p.height)
					downNode(node, "not synced")
					cc.stateMux.Lock()
					node.syncing = true
					cc.stateMux.Unlock()
				default:
					thisLag := headH - p.height
					nodeLagCheck(cc, node, thisLag)

					// node's OK, clear the note
					cc.stateMux.Lock()
					if node.down {
						node.lastMsg = ""
						node.wasDown = true
					}
					node.down = false
					node.syncing = false
					node.downSince = time.Unix(0, 0)
					node.headHeight = p.height
					cc.noNodes = false
					cc.stateMux.Unlock()
					if td.Prom {
						td.statsChan <- cc.mkUpdate(metricNodeDownSeconds, 0, node.Url)
					}
					l(fmt.Sprintf("🟢 %-12s node %s is healthy", chainName, node.Url))
				}
			}

			// Chain liveness and active-stream demotion use the HIGHEST head, not
			// merely the stream's own last block. A stale/upgrade-halted RPC can
			// report "healthy, not catching up" forever while another RPC is
			// already advancing the chain. If the active stream trails the best
			// synced peer by more than the tolerance, demote it and cancel its
			// websocket so the run loop reconnects to the highest-head node.
			cc.stateMux.Lock()
			curClientNil := cc.client == nil
			remote := ""
			if !curClientNil {
				remote = cc.client.Remote()
			}
			active := cc.activeRpc
			if active == "" && remote != "" {
				active = remote
			}
			var activeNode *NodeConfig
			for _, node := range cc.Nodes {
				if strings.TrimSuffix(node.Url, "/") == strings.TrimSuffix(active, "/") {
					activeNode = node
					break
				}
			}
			var activeHeight int64
			if activeNode != nil {
				for i := range probes {
					p := &probes[i]
					if p.node == activeNode && p.reachable && !p.wrongNetwork {
						activeHeight = p.height
						break
					}
				}
			}
			shouldSwitch := activeNode != nil && activeHeight > 0 &&
				bestSynced > activeHeight+cosmosHeadLagTolerance
			if headH > cc.lastBlockNum {
				// Evidence that the chain itself is advancing (our stream may be
				// behind while failing over): do not let watch() fire a false
				// stalled-chain alarm.
				cc.lastBlockTime = time.Now()
			}
			if shouldSwitch {
				activeNode.wsDown = true
				activeNode.lastMsg = fmt.Sprintf("active RPC %s is %d blocks behind chain head %d", activeNode.Url, bestSynced-activeHeight, bestSynced)
				if cc.wsCancel != nil {
					cc.wsCancel()
					cc.wsCancel = nil
				}
			}
			lastBlockNum := cc.lastBlockNum
			activeURL := active
			cc.stateMux.Unlock()
			if shouldSwitch {
				l(fmt.Sprintf("⚠️ %-12s active RPC %s is %d blocks behind chain head %d (%s), switching",
					cc.ChainId, activeURL, bestSynced-activeHeight, bestSynced, bestSyncedURL))
			}
			if activeURL != "" {
				l(fmt.Sprintf("🔌 %-12s active RPC %s (block %d)", cc.ChainId, activeURL, lastBlockNum))
			}

			cc.stateMux.RLock()
			clientNil = cc.client == nil
			remote = ""
			if !clientNil {
				remote = cc.client.Remote()
			}
			reselect := !clientNil && cc.clientNeedsReselect(remote)
			cc.stateMux.RUnlock()
			if clientNil {
				e := cc.newRpc()
				if e != nil {
					l("💥", cc.ChainId, e)
				}
			} else if reselect {
				// The websocket can outlive its node's HTTP api. Without this the
				// minute refresh keeps querying the broken node and the dashboard
				// shows a stale bonded/missed state (prod 2026-11-30).
				cc.reselectClient()
			}
			cc.stateMux.Lock()
			if cc.valInfo != nil {
				cc.lastValInfo = &ValInfo{
					Moniker:    cc.valInfo.Moniker,
					Bonded:     cc.valInfo.Bonded,
					Jailed:     cc.valInfo.Jailed,
					Tombstoned: cc.valInfo.Tombstoned,
					Missed:     cc.valInfo.Missed,
					Window:     cc.valInfo.Window,
					Conspub:    cc.valInfo.Conspub,
					Valcons:    cc.valInfo.Valcons,
				}
			}
			cc.stateMux.Unlock()
			err := cc.GetValInfo(false)
			if err != nil {
				l("❓ refreshing signing info for", cc.ValAddress, err)
			}
		}
	}
}

func (c *Config) pingHealthcheck() {
	if !c.Healthcheck.Enabled {
		return
	}

	ticker := time.NewTicker(c.Healthcheck.PingRate * time.Second)

	go func() {
		for range ticker.C {
			_, err := http.Get(c.Healthcheck.PingURL)
			if err != nil {
				l(fmt.Sprintf("❌ Failed to ping healthcheck URL: %s", err.Error()))
			} else {
				l(fmt.Sprintf("🏓 Successfully pinged healthcheck URL: %s", c.Healthcheck.PingURL))
			}
		}
	}()
}

// endpointRex matches the first a tag's hostname and port if present.
var endpointRex = regexp.MustCompile(`//([^/:]+)(:\d+)?`)

// guessPublicEndpoint attempts to deal with a shortcoming in the tendermint RPC client that doesn't allow path prefixes.
// The cosmos.directory requires them. This is a workaround to get the actual URL for the server behind their proxy.
// The RPC base URL will return links endpoints, and we can parse this to guess the original URL.
func guessPublicEndpoint(u string) string {
	resp, err := http.Get(u + "/")
	if err != nil {
		return u
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return u
	}
	_ = resp.Body.Close()
	matches := endpointRex.FindStringSubmatch(string(b))
	if len(matches) < 2 {
		// didn't work
		return u
	}
	proto := "https://"
	port := ":443"
	// will be 3 elements if there is a port no port means listening on https
	if len(matches) == 3 && matches[2] != "" && matches[2] != ":443" {
		proto = "http://"
		port = matches[2]
	}
	return proto + matches[1] + port
}
