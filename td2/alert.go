package tenderduty

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PagerDuty/go-pagerduty"
	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

type alertMsg struct {
	pd   bool
	disc bool
	tg   bool
	slk  bool
	po   bool

	severity string
	resolved bool
	chain    string
	message  string
	uniqueId string
	key      string

	tgChannel  string
	tgKey      string
	tgMentions string

	discHook     string
	discMentions string

	slkHook     string
	slkMentions string

	poToken    string
	poUser     string
	poSound    string
	poPriority int
	poRetry    int
	poExpire   int
}

type notifyDest uint8

const (
	pd notifyDest = iota
	tg
	di
	slk
	po
)

type alarmCache struct {
	SentPdAlarms   map[string]time.Time            `json:"sent_pd_alarms"`
	SentTgAlarms   map[string]time.Time            `json:"sent_tg_alarms"`
	SentDiAlarms   map[string]time.Time            `json:"sent_di_alarms"`
	SentSlkAlarms  map[string]time.Time            `json:"sent_slk_alarms"`
	SentPoAlarms   map[string]time.Time            `json:"sent_po_alarms"`
	AllAlarms      map[string]map[string]time.Time `json:"sent_all_alarms"`
	flappingAlarms map[string]map[string]time.Time
	notifyMux      sync.RWMutex
}

func (a *alarmCache) clearNoBlocks(chain string) {
	if a.AllAlarms == nil || a.AllAlarms[chain] == nil {
		return
	}
	a.notifyMux.Lock()
	defer a.notifyMux.Unlock()
	for clearAlarm := range a.AllAlarms[chain] {
		if strings.HasPrefix(clearAlarm, "stalled: have not seen a new block on") {
			delete(a.AllAlarms[chain], clearAlarm)
		}
	}
}

func (a *alarmCache) getCount(chain string) int {
	if a.AllAlarms == nil || a.AllAlarms[chain] == nil {
		return 0
	}
	a.notifyMux.RLock()
	defer a.notifyMux.RUnlock()
	return len(a.AllAlarms[chain])
}

// hasMessage reports whether a specific alarm message is currently active for a
// chain (present in the cache). This is the persistent source of truth for whether
// a stalled alarm needs resolving — unlike the runtime lastBlockAlarm flag, which
// the poller resets on every block and so cannot be relied on to survive a stall
// followed by recovery.
func (a *alarmCache) hasMessage(chain, message string) bool {
	a.notifyMux.RLock()
	defer a.notifyMux.RUnlock()
	return a.AllAlarms[chain] != nil && !a.AllAlarms[chain][message].IsZero()
}

func (a *alarmCache) clearAll(chain string) {
	if a.AllAlarms == nil || a.AllAlarms[chain] == nil {
		return
	}
	a.notifyMux.Lock()
	defer a.notifyMux.Unlock()
	a.AllAlarms[chain] = make(map[string]time.Time)
}

// alarms is used to prevent double notifications. State is saved on exit and
// restored on start (see saveOnExit in run.go and loadConfig in types.go).
var alarms = &alarmCache{
	SentPdAlarms:   make(map[string]time.Time),
	SentTgAlarms:   make(map[string]time.Time),
	SentDiAlarms:   make(map[string]time.Time),
	SentSlkAlarms:  make(map[string]time.Time),
	SentPoAlarms:   make(map[string]time.Time),
	AllAlarms:      make(map[string]map[string]time.Time),
	flappingAlarms: make(map[string]map[string]time.Time),
	notifyMux:      sync.RWMutex{},
}

func shouldNotify(msg *alertMsg, dest notifyDest) bool {
	alarms.notifyMux.Lock()
	defer alarms.notifyMux.Unlock()
	var whichMap map[string]time.Time
	var service string
	if alarms.AllAlarms[msg.chain] == nil {
		alarms.AllAlarms[msg.chain] = make(map[string]time.Time)
	}
	switch dest {
	case pd:
		whichMap = alarms.SentPdAlarms
		service = "PagerDuty"
	case tg:
		whichMap = alarms.SentTgAlarms
		service = "Telegram"
	case di:
		whichMap = alarms.SentDiAlarms
		service = "Discord"
	case slk:
		whichMap = alarms.SentSlkAlarms
		service = "Slack"
	case po:
		whichMap = alarms.SentPoAlarms
		service = "Pushover"
	}

	switch {
	case !whichMap[msg.message].IsZero() && !msg.resolved:
		// already sent this alert
		return false
	case !whichMap[msg.message].IsZero() && msg.resolved:
		// alarm is cleared
		delete(whichMap, msg.message)
		l(fmt.Sprintf("💜 Resolved     alarm on %s (%s) - notifying %s", msg.chain, msg.message, service))
		return true
	case msg.resolved:
		// it looks like we got a duplicate resolution or suppressed it. Note it and move on:
		l(fmt.Sprintf("😕 Not clearing alarm on %s (%s) - no corresponding alert %s", msg.chain, msg.message, service))
		return false
	}

	// check if the alarm is flapping, if we sent the same alert in the last five minutes, show a warning but don't alert
	if alarms.flappingAlarms[msg.chain] == nil {
		alarms.flappingAlarms[msg.chain] = make(map[string]time.Time)
	}

	// for pagerduty we perform some basic flap detection
	if dest == pd && msg.pd && alarms.flappingAlarms[msg.chain][msg.message].After(time.Now().Add(-5*time.Minute)) {
		l("🛑 flapping detected - suppressing pagerduty notification:", msg.chain, msg.message)
		return false
	} else if dest == pd && msg.pd {
		alarms.flappingAlarms[msg.chain][msg.message] = time.Now()
	}

	l(fmt.Sprintf("🚨 ALERT        new alarm on %s (%s) - notifying %s", msg.chain, msg.message, service))
	whichMap[msg.message] = time.Now()
	return true
}

func notifySlack(msg *alertMsg) (err error) {
	if !msg.slk {
		return
	}
	data, err := json.Marshal(buildSlackMessage(msg))
	if err != nil {
		return
	}

	req, err := http.NewRequest("POST", msg.slkHook, bytes.NewBuffer(data))
	if err != nil {
		return
	}

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	_ = resp.Body.Close()

	if resp.StatusCode != 200 {
		return fmt.Errorf("could not notify slack for %s got %d response", msg.chain, resp.StatusCode)
	}

	return
}

type SlackMessage struct {
	Text        string       `json:"text"`
	Attachments []Attachment `json:"attachments"`
}

type Attachment struct {
	Text      string `json:"text"`
	Color     string `json:"color"`
	Title     string `json:"title"`
	TitleLink string `json:"title_link"`
}

func buildSlackMessage(msg *alertMsg) *SlackMessage {
	prefix := "🚨 ALERT: "
	color := "danger"
	if msg.resolved {
		msg.message = "OK: " + msg.message
		prefix = "💜 Resolved: "
		color = "good"
	}
	return &SlackMessage{
		Text: msg.message,
		Attachments: []Attachment{
			{
				Title: fmt.Sprintf("TenderDuty %s %s %s", prefix, msg.chain, msg.slkMentions),
				Color: color,
			},
		},
	}
}

func notifyDiscord(msg *alertMsg) (err error) {
	if !msg.disc {
		return nil
	}
	if !shouldNotify(msg, di) {
		return nil
	}
	discPost := buildDiscordMessage(msg)
	client := &http.Client{}
	data, err := json.MarshalIndent(discPost, "", "  ")
	if err != nil {
		l("⚠️ Could not notify discord!", err)
		return err
	}

	req, err := http.NewRequest("POST", msg.discHook, bytes.NewBuffer(data))
	if err != nil {
		l("⚠️ Could not notify discord!", err)
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		l("⚠️ Could not notify discord!", err)
		return err
	}
	_ = resp.Body.Close()

	if resp.StatusCode != 204 {
		log.Println(resp)
		l("⚠️ Could not notify discord! Returned", resp.StatusCode)
		return err
	}
	return nil
}

type DiscordMessage struct {
	Username  string         `json:"username,omitempty"`
	AvatarUrl string         `json:"avatar_url,omitempty"`
	Content   string         `json:"content"`
	Embeds    []DiscordEmbed `json:"embeds,omitempty"`
}

type DiscordEmbed struct {
	Title       string `json:"title,omitempty"`
	Url         string `json:"url,omitempty"`
	Description string `json:"description"`
	Color       uint   `json:"color"`
}

func buildDiscordMessage(msg *alertMsg) *DiscordMessage {
	prefix := "🚨 ALERT: "
	if msg.resolved {
		prefix = "💜 Resolved: "
	}
	return &DiscordMessage{
		Username: "Tenderduty",
		Content:  prefix + msg.chain,
		Embeds: []DiscordEmbed{{
			Description: msg.message,
		}},
	}
}

func notifyTg(msg *alertMsg) (err error) {
	if !msg.tg {
		return nil
	}
	if !shouldNotify(msg, tg) {
		return nil
	}
	bot, err := tgbotapi.NewBotAPI(msg.tgKey)
	if err != nil {
		l("notify telegram:", err)
		return
	}

	prefix := "🚨 ALERT: "
	if msg.resolved {
		prefix = "💜 Resolved: "
	}

	mc := tgbotapi.NewMessageToChannel(msg.tgChannel, fmt.Sprintf("%s: %s - %s", msg.chain, prefix, msg.message))
	_, err = bot.Send(mc)
	if err != nil {
		l("telegram send:", err)
	}
	return err
}

// pushoverEndpoint can be overridden in tests.
var pushoverEndpoint = "https://api.pushover.net/1/messages.json"

func notifyPushover(msg *alertMsg) (err error) {
	if !msg.po {
		return nil
	}
	// Pushover is reserved for genuinely important (critical) notifications only:
	// it does not deliver resolves or non-critical alerts (Telegram/Discord/etc.
	// still receive the full stream). We still clear the dedup entry on resolve so
	// a later genuine re-fire of the same critical alarm is delivered rather than
	// suppressed — without this, a suppressed resolve would leave the sent-entry
	// in place and shouldNotify would drop the next fire as a duplicate.
	if msg.resolved {
		alarms.notifyMux.Lock()
		delete(alarms.SentPoAlarms, msg.message)
		alarms.notifyMux.Unlock()
		return nil
	}
	if msg.severity != "critical" {
		return nil
	}
	if !shouldNotify(msg, po) {
		return nil
	}
	priority := msg.poPriority
	form := url.Values{}
	form.Set("token", msg.poToken)
	form.Set("user", msg.poUser)
	form.Set("message", msg.message)
	form.Set("title", "🚨 ALERT: "+msg.chain)
	form.Set("priority", strconv.Itoa(priority))
	if priority == 2 {
		form.Set("retry", strconv.Itoa(msg.poRetry))
		form.Set("expire", strconv.Itoa(msg.poExpire))
	}
	if msg.poSound != "" {
		form.Set("sound", msg.poSound)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, e := client.PostForm(pushoverEndpoint, form)
	if e != nil {
		l("⚠️ Could not notify pushover!", e)
		return e
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("could not notify pushover for %s got %d", msg.chain, resp.StatusCode)
	}
	return nil
}

func notifyPagerduty(msg *alertMsg) (err error) {
	if !msg.pd {
		return nil
	}
	if !shouldNotify(msg, pd) {
		return nil
	}
	// key from the example, don't spam their api
	if msg.key == "aaaaaaaaaaaabbbbbbbbbbbbbcccccccccccc" {
		l("invalid pagerduty key")
		return
	}
	action := "trigger"
	if msg.resolved {
		action = "resolve"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = pagerduty.ManageEventWithContext(ctx, pagerduty.V2Event{
		RoutingKey: msg.key,
		Action:     action,
		DedupKey:   msg.uniqueId,
		Payload: &pagerduty.V2Payload{
			Summary:  msg.message,
			Source:   msg.uniqueId,
			Severity: msg.severity,
		},
	})
	return
}

func getAlarms(chain string) string {
	alarms.notifyMux.RLock()
	defer alarms.notifyMux.RUnlock()
	// don't show this info if the logs are disabled on the dashboard, potentially sensitive info could be leaked.
	if td.HideLogs || alarms.AllAlarms[chain] == nil {
		return ""
	}
	result := ""
	for k := range alarms.AllAlarms[chain] {
		result += "🚨 " + k + "\n"
	}
	return result
}

// alert creates a universal alert and pushes it to the alertChan to be delivered to appropriate services
func (c *Config) alert(chainName, message, severity string, resolved bool, id *string) {
	uniq := c.Chains[chainName].ValAddress
	if id != nil {
		uniq = *id
	}
	c.chainsMux.RLock()
	a := &alertMsg{
		pd:           c.Pagerduty.Enabled && c.Chains[chainName].Alerts.Pagerduty.Enabled,
		disc:         c.Discord.Enabled && c.Chains[chainName].Alerts.Discord.Enabled,
		tg:           c.Telegram.Enabled && c.Chains[chainName].Alerts.Telegram.Enabled,
		slk:          c.Slack.Enabled && c.Chains[chainName].Alerts.Slack.Enabled,
		po:           c.Pushover.Enabled && c.Chains[chainName].Alerts.Pushover.Enabled,
		severity:     severity,
		resolved:     resolved,
		chain:        chainName,
		message:      message,
		uniqueId:     uniq,
		key:          c.Chains[chainName].Alerts.Pagerduty.ApiKey,
		tgChannel:    c.Chains[chainName].Alerts.Telegram.Channel,
		tgKey:        c.Chains[chainName].Alerts.Telegram.ApiKey,
		tgMentions:   strings.Join(c.Chains[chainName].Alerts.Telegram.Mentions, " "),
		discHook:     c.Chains[chainName].Alerts.Discord.Webhook,
		discMentions: strings.Join(c.Chains[chainName].Alerts.Discord.Mentions, " "),
		slkHook:      c.Chains[chainName].Alerts.Slack.Webhook,
		poToken:      c.Chains[chainName].Alerts.Pushover.Token,
		poUser:       c.Chains[chainName].Alerts.Pushover.UserKey,
		poSound:      c.Chains[chainName].Alerts.Pushover.Sound,
		poPriority:   c.Chains[chainName].Alerts.Pushover.Priority,
		poRetry:      c.Chains[chainName].Alerts.Pushover.Retry,
		poExpire:     c.Chains[chainName].Alerts.Pushover.Expire,
	}
	c.alertChan <- a
	c.chainsMux.RUnlock()
	alarms.notifyMux.Lock()
	defer alarms.notifyMux.Unlock()
	if alarms.AllAlarms[chainName] == nil {
		alarms.AllAlarms[chainName] = make(map[string]time.Time)
	}
	if resolved && !alarms.AllAlarms[chainName][message].IsZero() {
		delete(alarms.AllAlarms[chainName], message)
		return
	} else if resolved {
		return
	}
	alarms.AllAlarms[chainName][message] = time.Now()
}

// stalledTransition decides the stalled-chain alarm transition given the last
// block time and current alarm state. It returns "fire" when the chain has been
// idle past the threshold and no alarm is active, "resolve" when an active alarm
// should clear (blocks are flowing again within the threshold, no block has ever
// been seen, or the alert type was disabled), and "" otherwise. Shared by the
// cosmos and gnoland providers via watch().
//
// The recover ("resolve") path is what clears a stalled alarm once blocks resume:
// without it the alarm lingered in the cache (and survived restart via saved
// state), keeping the dashboard's alert indicator blinking after a transient stall.
func stalledTransition(stalledAlerts bool, lastBlockAlarm bool, lastBlockTime time.Time, stalledMin int, now time.Time) string {
	if !stalledAlerts {
		// The alert type was disabled while an alarm was active: clear the cached
		// alarm, otherwise it stays on the dashboard forever (it survived restart
		// via saved state and nothing can resolve it anymore).
		if lastBlockAlarm {
			return "resolve"
		}
		return ""
	}
	if lastBlockTime.IsZero() {
		// never seen a block, so it cannot be stalled; clear a lingering alarm only
		if lastBlockAlarm {
			return "resolve"
		}
		return ""
	}
	stalled := lastBlockTime.Before(now.Add(-time.Duration(stalledMin) * time.Minute))
	switch {
	case stalled && !lastBlockAlarm:
		return "fire"
	case !stalled && lastBlockAlarm:
		return "resolve"
	default:
		return ""
	}
}

// inactiveTransition decides the validator-inactive (jailed/tombstoned) alarm
// transition and mirrors stalledTransition: the resolve decision is driven by
// whether the alarm is actually present in the cache (alarmActive = hasMessage),
// not by the bonded-state diff alone. The bonded diff can persist between health
// refreshes for up to a minute (gnoMonitorHealth ticks every minute), so without
// the cache gate watch() would re-fire the resolve every 2s tick and shouldNotify
// would spam "no corresponding alert" for every sink — the prod log noise seen
// when a gno validator was transiently misread as inactive and then recovered.
func inactiveTransition(alertIfInactive, lastBonded, curBonded, alarmActive bool) string {
	if !alertIfInactive {
		// Disabled while an alarm was active: resolve it instead of leaving it
		// stuck in the cache/dashboard.
		if alarmActive {
			return "resolve"
		}
		return ""
	}
	switch {
	case !curBonded && lastBonded && !alarmActive:
		return "fire"
	case curBonded && !lastBonded && alarmActive:
		return "resolve"
	default:
		return ""
	}
}

func percentageMissedTransition(percentageAlerts bool, alarmActive bool, missed int64, window int64, limit int) string {
	if !percentageAlerts {
		// Disabled while an alarm was active: resolve instead of leaving a
		// phantom alarm (this is what happened after switching gno to
		// percentage_enabled: no with a cached false alarm).
		if alarmActive {
			return "resolve"
		}
		return ""
	}
	if window <= 0 {
		return ""
	}
	overLimit := 100*float64(missed)/float64(window) > float64(limit)
	switch {
	case overLimit && !alarmActive:
		return "fire"
	case !overLimit && alarmActive:
		return "resolve"
	default:
		return ""
	}
}

// watch handles monitoring for missed blocks, stalled chain, node downtime
// and also updates a few prometheus stats
// Node-lag detection (node behind head) runs in monitorHealth via nodeLagCheck().
// currentAlarmMessages holds the exact cache keys the current config/state
// would produce for each threshold-bearing alarm type.
type currentAlarmMessages struct {
	stalled     string
	consecutive string
	percentage  string
	vote        string
}

// obsolete reports whether msg is a cached alarm of a known configurable type
// that the current configuration no longer produces: the alert type is
// disabled, or the message embeds a threshold/moniker/wording that changed.
// Alarm types not covered here (node-down, no-RPC-endpoints) are left alone.
func (cur currentAlarmMessages) obsolete(msg string, a AlertConfig) bool {
	switch {
	case strings.HasPrefix(msg, "stalled: have not seen a new block on "):
		return !a.StalledAlerts || msg != cur.stalled
	case strings.Contains(msg, " is no longer active: validator is "):
		return !a.AlertIfInactive
	case strings.Contains(msg, " has missed > "):
		return !a.PercentageAlerts || msg != cur.percentage
	case strings.Contains(msg, " has missed "):
		return !a.ConsecutiveAlerts || msg != cur.consecutive
	case strings.Contains(msg, " has not voted on "):
		// embeds espresso_vote_lag_views and the moniker; a config change would
		// otherwise leave the old message in the cache forever.
		return msg != cur.vote
	}
	return false
}

// clearObsoleteAlarms resolves cached alarms that obsolete() flags. Called once
// when watch() starts: without it a disabled alert type (or a changed threshold)
// leaves a phantom alarm in the cache and on the dashboard forever, because the
// cache is keyed by the generated message text.
func (cc *ChainConfig) clearObsoleteAlarms() {
	cc.stateMux.RLock()
	moniker := ""
	if cc.valInfo != nil {
		moniker = cc.valInfo.Moniker
	}
	cc.stateMux.RUnlock()
	if moniker == "" || moniker == "not connected" {
		return
	}
	windowDesc := "slashing window's"
	consecWhat := "blocks"
	pctMsg := ""
	voteMsg := ""
	switch cc.Type {
	case "gnoland":
		windowDesc = "signing-health window's"
	case "espresso":
		consecWhat = "leader duties"
		pctMsg = fmt.Sprintf("%s has missed > %d%% of its assigned leader duties on %s", moniker, cc.Alerts.Window, cc.ChainId)
		thr := int64(cc.EspressoVoteLagViews)
		if thr <= 0 {
			thr = espressoDefaultVoteLag
		}
		voteMsg = fmt.Sprintf("%s has not voted on %s in %d views", moniker, cc.ChainId, thr)
	}
	if pctMsg == "" {
		pctMsg = fmt.Sprintf("%s has missed > %d%% of the %s blocks on %s", moniker, cc.Alerts.Window, windowDesc, cc.ChainId)
	}
	cur := currentAlarmMessages{
		stalled:     fmt.Sprintf("stalled: have not seen a new block on %s in %d minutes", cc.ChainId, cc.Alerts.Stalled),
		consecutive: fmt.Sprintf("%s has missed %d %s on %s", moniker, cc.Alerts.ConsecutiveMissed, consecWhat, cc.ChainId),
		percentage:  pctMsg,
		vote:        voteMsg,
	}
	alarms.notifyMux.RLock()
	msgs := make([]string, 0, len(alarms.AllAlarms[cc.name]))
	for m := range alarms.AllAlarms[cc.name] {
		msgs = append(msgs, m)
	}
	alarms.notifyMux.RUnlock()
	for _, m := range msgs {
		if cur.obsolete(m, cc.Alerts) {
			td.alert(cc.name, m, "info", true, nil)
		}
	}
}

func (cc *ChainConfig) watch() {
	var noNodes bool
	nodeAlarms := make(map[string]bool)

	// wait until we have a moniker:
	noNodesSec := 0 // delay a no-nodes alarm for 30 seconds, too noisy.
	for {
		cc.stateMux.RLock()
		waiting := cc.valInfo == nil || cc.valInfo.Moniker == "not connected"
		noNodesActive := cc.noNodes
		valcons := ""
		if cc.valInfo != nil {
			valcons = cc.valInfo.Valcons
		}
		cc.stateMux.RUnlock()
		if waiting {
			time.Sleep(time.Second)
			if cc.Alerts.AlertIfNoServers && !noNodes && noNodesActive && noNodesSec >= 60*td.NodeDownMin {
				noNodes = true
				td.alert(
					cc.name,
					fmt.Sprintf("no RPC endpoints are working for %s", cc.ChainId),
					"critical",
					false,
					&valcons,
				)
			}
			noNodesSec += 1
			continue
		}
		noNodesSec = 0
		break
	}
	// Clear cached alarms the current config can no longer produce (alert type
	// disabled or a threshold/moniker it embeds changed). The cache key IS the
	// message text, so such an entry would otherwise never resolve and would
	// stay on the dashboard forever — e.g. percentage disabled + percentage_missed
	// omitted kept a state-restored false "missed > 10%" alarm active
	// (prod 2026-11-19).
	cc.clearObsoleteAlarms()
	// initial stat creation for nodes, we only update again if the node is positive
	if td.Prom {
		for _, node := range cc.Nodes {
			td.statsChan <- cc.mkUpdate(metricNodeDownSeconds, 0, node.Url)
		}
	}

	for {
		time.Sleep(2 * time.Second)
		cc.stateMux.Lock()

		// alert if we can't monitor
		switch {
		case cc.Alerts.AlertIfNoServers && !noNodes && cc.noNodes:
			noNodesSec += 2
			if noNodesSec <= 30*td.NodeDownMin {
				if noNodesSec%20 == 0 {
					l(fmt.Sprintf("no nodes available on %s for %d seconds, deferring alarm", cc.ChainId, noNodesSec))
				}
				noNodes = false
			} else {
				noNodesSec = 0
				noNodes = true
				td.alert(
					cc.name,
					fmt.Sprintf("no RPC endpoints are working for %s", cc.ChainId),
					"critical",
					false,
					&cc.valInfo.Valcons,
				)
			}
		case cc.Alerts.AlertIfNoServers && noNodes && !cc.noNodes:
			noNodes = false
			td.alert(
				cc.name,
				fmt.Sprintf("no RPC endpoints are working for %s", cc.ChainId),
				"critical",
				true,
				&cc.valInfo.Valcons,
			)
		default:
			noNodesSec = 0
		}

		// stalled chain detection. The transition is driven by whether a stalled
		// alarm is actually present in the cache (persistent source of truth), not
		// the runtime lastBlockAlarm flag — the poller resets that on every block,
		// so by the time watch() runs after a recovery it is already false and a
		// resolve would never fire, leaving the alarm (and the dashboard indicator)
		// stuck. Using hasMessage makes both the live recover and a restart-after-
		// recover clear the lingering alarm.
		stalledMsg := fmt.Sprintf("stalled: have not seen a new block on %s in %d minutes", cc.ChainId, cc.Alerts.Stalled)
		switch stalledTransition(cc.Alerts.StalledAlerts, alarms.hasMessage(cc.name, stalledMsg), cc.lastBlockTime, cc.Alerts.Stalled, time.Now()) {
		case "fire":
			// chain is stalled, send an alert
			cc.lastBlockAlarm = true
			td.alert(cc.name, stalledMsg, "critical", false, &cc.valInfo.Valcons)
			// No blocks are arriving, so PollRun/WsRun send no dashboard updates:
			// push the stalled state ourselves or the dashboard keeps showing the
			// last pre-halt snapshot with zero active alerts.
			cc.pushStatus()
		case "resolve":
			// blocks are flowing again (or we never saw one); clear the alarm
			cc.lastBlockAlarm = false
			td.alert(cc.name, stalledMsg, "info", true, &cc.valInfo.Valcons)
			alarms.clearNoBlocks(cc.name)
			cc.pushStatus()
		}

		// jailed/inactive detection - only alert on a real transition. The resolve
		// decision is gated on the alarm actually being present in the cache
		// (persistent source of truth), the same pattern as the stalled alarm;
		// otherwise a bonded-state diff that lingers until the next health refresh
		// would re-fire the resolve every 2s tick and spam "no corresponding alert".
		if cc.lastValInfo != nil && cc.lastValInfo.Moniker == cc.valInfo.Moniker {
			inactive := "jailed"
			switch {
			case cc.Type == "gnoland", cc.Type == "espresso":
				// Neither gno.land nor Espresso has a jail/slashing module:
				// leaving the active set is the only way to become inactive.
				inactive = "not in the active set"
			case cc.valInfo.Tombstoned:
				// don't worry about changing it back ... lol.
				inactive = "☠️ tombstoned 🪦"
			}
			inactiveMsg := fmt.Sprintf("%s is no longer active: validator is %s", cc.valInfo.Moniker, inactive)
			id := cc.valInfo.Valcons + "jailed"
			switch inactiveTransition(cc.Alerts.AlertIfInactive, cc.lastValInfo.Bonded, cc.valInfo.Bonded, alarms.hasMessage(cc.name, inactiveMsg)) {
			case "fire":
				td.alert(cc.name, inactiveMsg, "critical", false, &id)
			case "resolve":
				td.alert(cc.name, inactiveMsg, "info", true, &id)
			}
		}

		// consecutive missed block alarms. The decision is driven by the alarm
		// cache (the persistent source of truth), mirroring stalled/inactive: a
		// restart keeps a delivering alarm delivering, and disabling the alert
		// type clears a previously active alarm instead of leaving it stuck.
		consecWhat := "blocks"
		if cc.Type == "espresso" {
			// One "block" for an Espresso validator is a leader duty: a view it
			// was assigned to propose. Participation rates are epoch-level, so
			// this counter is the only real-time miss signal.
			consecWhat = "leader duties"
		}
		consecMsg := fmt.Sprintf("%s has missed %d %s on %s", cc.valInfo.Moniker, cc.Alerts.ConsecutiveMissed, consecWhat, cc.ChainId)
		consecActive := alarms.hasMessage(cc.name, consecMsg)
		overConsecutive := int(cc.statConsecutiveMiss) >= cc.Alerts.ConsecutiveMissed
		switch {
		case !consecActive && cc.Alerts.ConsecutiveAlerts && overConsecutive:
			id := cc.valInfo.Valcons + "consecutive"
			td.alert(cc.name, consecMsg, cc.Alerts.ConsecutivePriority, false, &id)
			cc.activeAlerts = alarms.getCount(cc.name)
		case consecActive && (!cc.Alerts.ConsecutiveAlerts || !overConsecutive):
			id := cc.valInfo.Valcons + "consecutive"
			td.alert(cc.name, consecMsg, "info", true, &id)
			cc.activeAlerts = alarms.getCount(cc.name)
		}

		// window percentage missed block alarms (same cache-driven pattern).
		windowDesc := "slashing window's"
		if cc.Type == "gnoland" {
			// gno has no slashing; the window is a local signing-health window.
			windowDesc = "signing-health window's"
		}
		pctMsg := fmt.Sprintf("%s has missed > %d%% of the %s blocks on %s", cc.valInfo.Moniker, cc.Alerts.Window, windowDesc, cc.ChainId)
		pctID := cc.valInfo.Valcons + "percent"
		if cc.Type == "espresso" {
			// The window counts assigned leader duties, not blocks: say so.
			pctMsg = fmt.Sprintf("%s has missed > %d%% of its assigned leader duties on %s", cc.valInfo.Moniker, cc.Alerts.Window, cc.ChainId)
			minWin := int64(espressoPercentageMinWindow)
			if cc.EspressoDutyWindow > 0 && int64(cc.EspressoDutyWindow) < minWin {
				// Never require more duties than the configured window can hold,
				// or a small espresso_duty_window would silently disable the alarm.
				minWin = int64(cc.EspressoDutyWindow)
			}
			switch {
			case cc.valInfo.Window < minWin:
				// One miss in a 2-duty window is "50%": a meaningless critical on
				// a fresh start. consecutive_missed already covers individual
				// misses; only resolve a stale alarm (config shrank the window).
				if alarms.hasMessage(cc.name, pctMsg) {
					td.alert(cc.name, pctMsg, "info", true, &pctID)
					cc.activeAlerts = alarms.getCount(cc.name)
				}
			default:
				switch percentageMissedTransition(cc.Alerts.PercentageAlerts, alarms.hasMessage(cc.name, pctMsg), cc.valInfo.Missed, cc.valInfo.Window, cc.Alerts.Window) {
				case "fire":
					td.alert(cc.name, pctMsg, cc.Alerts.PercentagePriority, false, &pctID)
					cc.activeAlerts = alarms.getCount(cc.name)
				case "resolve":
					td.alert(cc.name, pctMsg, "info", true, &pctID)
					cc.activeAlerts = alarms.getCount(cc.name)
				}
			}
		} else {
			switch percentageMissedTransition(cc.Alerts.PercentageAlerts, alarms.hasMessage(cc.name, pctMsg), cc.valInfo.Missed, cc.valInfo.Window, cc.Alerts.Window) {
			case "fire":
				td.alert(cc.name, pctMsg, cc.Alerts.PercentagePriority, false, &pctID)
				cc.activeAlerts = alarms.getCount(cc.name)
			case "resolve":
				td.alert(cc.name, pctMsg, "info", true, &pctID)
				cc.activeAlerts = alarms.getCount(cc.name)
			}
		}

		// Espresso-specific alarms: validator node unreachable and "not voting".
		// Both are cache-driven (AllAlarms presence) like every other alarm, so a
		// restart keeps a delivering alarm delivering and a recovered condition
		// clears the entry instead of leaving a phantom on the dashboard.
		if cc.Type == "espresso" {
			if cc.espressoNode != nil {
				nodeMsg := fmt.Sprintf("validator node %s is not responding on %s", cc.espressoNode.Url, cc.ChainId)
				downLong := cc.espressoNode.down && !cc.espressoNode.downSince.IsZero() &&
					time.Since(cc.espressoNode.downSince) > time.Duration(td.NodeDownMin)*time.Minute
				nodeID := cc.espressoNode.Url + "espresso-node"
				switch {
				case !alarms.hasMessage(cc.name, nodeMsg) && downLong:
					td.alert(cc.name, nodeMsg, td.NodeDownSeverity, false, &nodeID)
					cc.activeAlerts = alarms.getCount(cc.name)
				case alarms.hasMessage(cc.name, nodeMsg) && !cc.espressoNode.down:
					td.alert(cc.name, nodeMsg, "info", true, &nodeID)
					cc.activeAlerts = alarms.getCount(cc.name)
				}
			}
			// "not voting": last_voted_view trails current_view. A node that lost
			// consensus connectivity still serves metrics, so only this lag shows
			// that the chain is healthy but this validator is not participating.
			// (The epoch participation endpoint is ~epoch-granular; useless here.)
			thr := int64(cc.EspressoVoteLagViews)
			if thr <= 0 {
				thr = espressoDefaultVoteLag
			}
			if cc.espressoMetricsValid && cc.valInfo != nil {
				voteMsg := fmt.Sprintf("%s has not voted on %s in %d views", cc.valInfo.Moniker, cc.ChainId, thr)
				voteID := cc.valInfo.Valcons + "votelag"
				nodeDown := cc.espressoNode != nil && cc.espressoNode.down
				switch {
				case nodeDown:
					// The node-down alarm owns this failure; resolve a stale
					// not-voting entry so it cannot linger in the cache.
					if alarms.hasMessage(cc.name, voteMsg) {
						td.alert(cc.name, voteMsg, "info", true, &voteID)
						cc.activeAlerts = alarms.getCount(cc.name)
					}
				case !alarms.hasMessage(cc.name, voteMsg) && cc.espressoVoteLag >= thr:
					td.alert(cc.name, voteMsg, "warning", false, &voteID)
					cc.activeAlerts = alarms.getCount(cc.name)
				case alarms.hasMessage(cc.name, voteMsg) && cc.espressoVoteLag < thr:
					td.alert(cc.name, voteMsg, "info", true, &voteID)
					cc.activeAlerts = alarms.getCount(cc.name)
				}
			}
		}

		// node down alarms
		for _, node := range cc.Nodes {
			// window percentage missed block alarms
			if node.AlertIfDown && node.down && !node.wasDown && !node.downSince.IsZero() &&
				time.Since(node.downSince) > time.Duration(td.NodeDownMin)*time.Minute {
				// alert on dead node
				if !nodeAlarms[node.Url] {
					cc.activeAlerts = alarms.getCount(cc.name)
				} else {
					continue
				}
				nodeAlarms[node.Url] = true // used to keep active alert count correct
				td.alert(
					cc.name,
					fmt.Sprintf("Severity: %s\nRPC node %s has been down for > %d minutes on %s", td.NodeDownSeverity, node.Url, td.NodeDownMin, cc.ChainId),
					td.NodeDownSeverity,
					false,
					&node.Url,
				)
			} else if node.AlertIfDown && !node.down && node.wasDown {
				// clear the alert
				nodeAlarms[node.Url] = false
				node.wasDown = false
				nodeDownMsg := fmt.Sprintf("Severity: %s\nRPC node %s has been down for > %d minutes on %s", td.NodeDownSeverity, node.Url, td.NodeDownMin, cc.ChainId)
				// Only resolve an alarm that actually fired: a blip shorter than
				// node_down_alert_minutes never fired one, and resolving it made
				// every sink log "no corresponding alert" (prod 2026-11-30).
				if alarms.hasMessage(cc.name, nodeDownMsg) {
					td.alert(cc.name, nodeDownMsg, "info", true, &node.Url)
				}
				cc.activeAlerts = alarms.getCount(cc.name)
			}
		}

		if td.Prom {
			// raw block timer, ignoring finalized state
			td.statsChan <- cc.mkUpdateWithMoniker(metricLastBlockSecondsNotFinal, time.Since(cc.lastBlockTime).Seconds(), "", cc.valInfo.Moniker)
			// update node-down times for prometheus
			for _, node := range cc.Nodes {
				if node.down && !node.downSince.IsZero() {
					td.statsChan <- cc.mkUpdateWithMoniker(metricNodeDownSeconds, time.Since(node.downSince).Seconds(), node.Url, cc.valInfo.Moniker)
				}
			}
		}
		cc.stateMux.Unlock()
	}
}
