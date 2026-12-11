package intake

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
)

const (
	// DefaultSlackAPIBaseURL is the default Slack Web API endpoint.
	DefaultSlackAPIBaseURL = "https://slack.com/api"

	defaultReconnectBaseDelay = 1 * time.Second
	defaultReconnectMaxDelay  = 30 * time.Second
)

// SlackConfig configures the outbound-only Slack Socket Mode connector.
// Zero public inbound ports are required: the connector opens outbound HTTPS
// calls to apps.connections.open and chat.postMessage and maintains an
// outbound RFC 6455 WebSocket session.
type SlackConfig struct {
	Name               string
	AppToken           string
	AppTokenFile       string
	BotToken           string
	BotTokenFile       string
	APIBaseURL         string
	DefaultWorkClass   string
	DefaultTrigger     workclass.Trigger
	AllowedChannels    []string
	BotUserID          string
	HTTPClient         *http.Client
	WSConfig           WSConfig
	ReconnectBaseDelay time.Duration
	ReconnectMaxDelay  time.Duration
	Logger             *slog.Logger
}

// SlackConnector implements IntakeConnector over Slack Socket Mode.
type SlackConnector struct {
	name               string
	appToken           string
	botToken           string
	apiBaseURL         *url.URL
	defaultWorkClass   string
	defaultTrigger     workclass.Trigger
	allowedChannels    []string
	botUserID          string
	httpClient         *http.Client
	wsConfig           WSConfig
	reconnectBaseDelay time.Duration
	reconnectMaxDelay  time.Duration
	log                *slog.Logger
	redactor           *secretRedactor
}

// NewSlackConnector validates cfg and constructs a SlackConnector.
func NewSlackConnector(cfg SlackConfig) (*SlackConnector, error) {
	appTok, err := resolveSecret(cfg.AppToken, cfg.AppTokenFile)
	if err != nil {
		return nil, fmt.Errorf("slack app token: %w", err)
	}
	if appTok == "" {
		return nil, errors.New("slack app_token or app_token_file is required for Socket Mode")
	}
	botTok, err := resolveSecret(cfg.BotToken, cfg.BotTokenFile)
	if err != nil {
		return nil, fmt.Errorf("slack bot token: %w", err)
	}
	if botTok == "" {
		return nil, errors.New("slack bot_token or bot_token_file is required for thread callbacks")
	}

	rawAPI := strings.TrimSpace(cfg.APIBaseURL)
	if rawAPI == "" {
		rawAPI = DefaultSlackAPIBaseURL
	}
	apiURL, err := parseHTTPBaseURL(rawAPI)
	if err != nil {
		return nil, fmt.Errorf("slack api_base_url: %w", err)
	}

	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = string(SourceSlack)
	}
	defaultTrigger := cfg.DefaultTrigger
	if defaultTrigger == "" {
		defaultTrigger = workclass.TriggerManual
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	baseDelay := cfg.ReconnectBaseDelay
	if baseDelay <= 0 {
		baseDelay = defaultReconnectBaseDelay
	}
	maxDelay := cfg.ReconnectMaxDelay
	if maxDelay <= 0 {
		maxDelay = defaultReconnectMaxDelay
	}
	if maxDelay < baseDelay {
		maxDelay = baseDelay
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	return &SlackConnector{
		name:               name,
		appToken:           appTok,
		botToken:           botTok,
		apiBaseURL:         apiURL,
		defaultWorkClass:   strings.TrimSpace(cfg.DefaultWorkClass),
		defaultTrigger:     defaultTrigger,
		allowedChannels:    cleanStringList(cfg.AllowedChannels),
		botUserID:          strings.TrimSpace(cfg.BotUserID),
		httpClient:         httpClient,
		wsConfig:           cfg.WSConfig,
		reconnectBaseDelay: baseDelay,
		reconnectMaxDelay:  maxDelay,
		log:                log,
		redactor:           newSecretRedactor(appTok, botTok),
	}, nil
}

// Name implements IntakeConnector.
func (c *SlackConnector) Name() string { return c.name }

// Source implements IntakeConnector.
func (c *SlackConnector) Source() Source { return SourceSlack }

// SecretValues returns raw token values for upstream log/error redactors.
func (c *SlackConnector) SecretValues() []string {
	if c == nil {
		return nil
	}
	return []string{c.appToken, c.botToken}
}

// Start runs the outbound Slack Socket Mode session loop with bounded
// exponential backoff until ctx is canceled.
func (c *SlackConnector) Start(ctx context.Context, handler IntakeHandlerFunc) error {
	if handler == nil {
		return errors.New("slack connector requires a non-nil intake handler")
	}
	backoff := c.reconnectBaseDelay
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		connectedAt := time.Now()
		err := c.runSession(ctx, handler)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Since(connectedAt) >= 30*time.Second {
			backoff = c.reconnectBaseDelay
		}
		if err != nil {
			c.log.Warn("slack socket mode session ended; reconnecting",
				slog.String("connector", c.name),
				slog.Duration("backoff", backoff),
				slog.String("error", c.redactor.scrub(err.Error())))
		}
		if err := sleepWithContext(ctx, backoff); err != nil {
			return err
		}
		backoff = min(backoff*2, c.reconnectMaxDelay)
	}
}

type slackOpenResponse struct {
	OK    bool   `json:"ok"`
	URL   string `json:"url"`
	Error string `json:"error,omitempty"`
}

type slackEnvelope struct {
	EnvelopeID string          `json:"envelope_id"`
	Type       string          `json:"type"`
	Reason     string          `json:"reason,omitempty"`
	Payload    json.RawMessage `json:"payload,omitempty"`
}

type slackEventsAPIPayload struct {
	EventID string          `json:"event_id"`
	TeamID  string          `json:"team_id"`
	Event   slackInnerEvent `json:"event"`
}

type slackInnerEvent struct {
	Type        string `json:"type"`
	SubType     string `json:"subtype,omitempty"`
	Channel     string `json:"channel"`
	ChannelType string `json:"channel_type,omitempty"`
	User        string `json:"user"`
	BotID       string `json:"bot_id,omitempty"`
	Text        string `json:"text"`
	TS          string `json:"ts"`
	ThreadTS    string `json:"thread_ts,omitempty"`
}

func (c *SlackConnector) runSession(ctx context.Context, handler IntakeHandlerFunc) error {
	wsURL, err := c.openConnection(ctx)
	if err != nil {
		return err
	}
	ws, err := DialWS(ctx, wsURL, c.wsConfig)
	if err != nil {
		return fmt.Errorf("slack socket mode dial: %w", err)
	}
	defer func() { _ = ws.Close(WSCloseNormalClosure, "shutdown") }()

	c.log.Info("slack socket mode connected", slog.String("connector", c.name))

	for {
		msgType, raw, err := ws.ReadMessage(ctx)
		if err != nil {
			return err
		}
		if msgType != WSTextMessage && msgType != WSBinaryMessage {
			continue
		}
		var env slackEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			c.log.Warn("slack socket mode malformed envelope",
				slog.String("connector", c.name),
				slog.String("error", err.Error()))
			continue
		}

		// Per Slack Socket Mode protocol, every envelope carrying an envelope_id
		// must be acknowledged promptly on the WebSocket.
		if env.EnvelopeID != "" {
			if err := ws.WriteJSON(ctx, map[string]string{"envelope_id": env.EnvelopeID}); err != nil {
				return fmt.Errorf("slack socket mode ack: %w", err)
			}
		}

		switch env.Type {
		case "hello":
			c.log.Info("slack socket mode hello received", slog.String("connector", c.name))
		case "disconnect":
			c.log.Info("slack socket mode disconnect requested",
				slog.String("connector", c.name),
				slog.String("reason", env.Reason))
			return nil
		case "events_api":
			c.handleEventsAPI(ctx, env.EnvelopeID, env.Payload, handler)
		}
	}
}

func (c *SlackConnector) openConnection(ctx context.Context) (string, error) {
	u := *c.apiBaseURL
	u.Path = strings.TrimRight(c.apiBaseURL.Path, "/") + "/apps.connections.open"

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), http.NoBody)
	if err != nil {
		return "", fmt.Errorf("build apps.connections.open request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.appToken)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", errors.New(c.redactor.scrub(fmt.Sprintf("apps.connections.open failed: %v", err)))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", errors.New(c.redactor.scrub(fmt.Sprintf("read apps.connections.open response: %v", err)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("slack apps.connections.open returned HTTP %d", resp.StatusCode)
	}
	var parsed slackOpenResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", fmt.Errorf("decode apps.connections.open response: %w", err)
	}
	if !parsed.OK || strings.TrimSpace(parsed.URL) == "" {
		return "", fmt.Errorf("slack apps.connections.open rejected: %s", firstNonEmpty(parsed.Error, "missing websocket url"))
	}
	return strings.TrimSpace(parsed.URL), nil
}

func (c *SlackConnector) handleEventsAPI(ctx context.Context, envelopeID string, payload json.RawMessage, handler IntakeHandlerFunc) {
	var evPayload slackEventsAPIPayload
	if err := json.Unmarshal(payload, &evPayload); err != nil {
		c.log.Warn("slack events_api decode failed",
			slog.String("connector", c.name),
			slog.String("error", err.Error()))
		return
	}

	ev := evPayload.Event
	if ev.BotID != "" || ev.SubType == "bot_message" {
		return
	}
	if c.botUserID != "" && ev.User == c.botUserID {
		return
	}

	switch ev.Type {
	case "app_mention":
		// Always eligible.
	case "message":
		if ev.ChannelType != "im" || ev.SubType != "" {
			return
		}
	default:
		return
	}

	if len(c.allowedChannels) > 0 && !slices.Contains(c.allowedChannels, ev.Channel) {
		c.log.Info("slack channel ignored by allowlist",
			slog.String("connector", c.name),
			slog.String("channel", ev.Channel))
		return
	}

	dir := ParseMentionDirective(ev.Text)
	wcID := firstNonEmpty(dir.WorkClassID, c.defaultWorkClass)
	trigger := dir.Trigger
	if trigger == "" {
		trigger = c.defaultTrigger
	}
	threadTS := firstNonEmpty(ev.ThreadTS, ev.TS)

	req := InboundRequest{
		Source:      SourceSlack,
		Connector:   c.name,
		Trigger:     trigger,
		WorkClassID: wcID,
		Title:       dir.Title,
		Description: dir.Description,
		Body:        ev.Text,
		Repo:        dir.Repo,
		ActorID:     ev.User,
		Thread: ThreadRef{
			Source:      SourceSlack,
			ChannelID:   ev.Channel,
			ThreadID:    threadTS,
			MessageID:   ev.TS,
			WorkspaceID: evPayload.TeamID,
		},
		ExternalEventID: firstNonEmpty(evPayload.EventID, envelopeID),
		ReceivedAt:      time.Now().UTC(),
	}

	if _, err := handler(ctx, req); err != nil {
		c.log.Info("slack intake request rejected",
			slog.String("connector", c.name),
			slog.String("channel", ev.Channel),
			slog.String("thread_ts", threadTS),
			slog.String("error", c.redactor.scrub(err.Error())))
	}
}

// PostStatus posts a workstream status reply into the originating Slack thread
// using chat.postMessage over outbound HTTPS.
func (c *SlackConnector) PostStatus(ctx context.Context, cb StatusCallback) error {
	if c == nil {
		return errors.New("slack connector is nil")
	}
	channel := strings.TrimSpace(cb.Thread.ChannelID)
	if channel == "" {
		return errors.New("slack callback requires thread.channel_id")
	}

	u := *c.apiBaseURL
	u.Path = strings.TrimRight(c.apiBaseURL.Path, "/") + "/chat.postMessage"

	payload := map[string]any{
		"channel": channel,
		"text":    FormatStatusMessage(cb),
	}
	if threadTS := firstNonEmpty(cb.Thread.ThreadID, cb.Thread.MessageID); threadTS != "" {
		payload["thread_ts"] = threadTS
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal slack chat.postMessage: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build slack chat.postMessage request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.botToken)
	req.Header.Set("Content-Type", "application/json; charset=utf-8")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return errors.New(c.redactor.scrub(fmt.Sprintf("slack chat.postMessage failed: %v", err)))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return errors.New(c.redactor.scrub(fmt.Sprintf("read slack chat.postMessage response: %v", err)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("slack chat.postMessage returned HTTP %d", resp.StatusCode)
	}
	var apiResp struct {
		OK    bool   `json:"ok"`
		Error string `json:"error,omitempty"`
	}
	if err := json.Unmarshal(body, &apiResp); err != nil {
		return fmt.Errorf("decode slack chat.postMessage response: %w", err)
	}
	if !apiResp.OK {
		return fmt.Errorf("slack chat.postMessage error: %s", firstNonEmpty(apiResp.Error, "unknown_error"))
	}
	return nil
}

func parseHTTPBaseURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%q is not a valid http(s) URL", raw)
	}
	if u.User != nil {
		return nil, errors.New("credentials must not be embedded in URL")
	}
	return u, nil
}

func cleanStringList(items []string) []string {
	var out []string
	for _, s := range items {
		if trimmed := strings.TrimSpace(s); trimmed != "" && !slices.Contains(out, trimmed) {
			out = append(out, trimmed)
		}
	}
	return out
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
