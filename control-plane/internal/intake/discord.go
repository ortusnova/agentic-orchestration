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
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
)

const (
	// DefaultDiscordAPIBaseURL is the default Discord REST API v10 base URL.
	DefaultDiscordAPIBaseURL = "https://discord.com/api/v10"

	// DefaultDiscordIntents requests GUILDS (1<<0), GUILD_MESSAGES (1<<9),
	// DIRECT_MESSAGES (1<<12), and MESSAGE_CONTENT (1<<15).
	DefaultDiscordIntents = (1 << 0) | (1 << 9) | (1 << 12) | (1 << 15)

	discordOpDispatch            = 0
	discordOpHeartbeat           = 1
	discordOpIdentify            = 2
	discordOpReconnect           = 7
	discordOpInvalidSession      = 9
	discordOpHello               = 10
	discordOpHeartbeatACK        = 11
	discordMinHeartbeatInterval  = 20 * time.Millisecond
	discordDefaultHeartbeatDelay = 45 * time.Second
)

// DiscordConfig configures the outbound-only Discord Gateway WebSocket
// connector. Zero public inbound ports are required.
type DiscordConfig struct {
	Name               string
	BotToken           string
	BotTokenFile       string
	APIBaseURL         string
	GatewayURL         string
	Intents            int
	BotUserID          string
	DefaultWorkClass   string
	DefaultTrigger     workclass.Trigger
	AllowedChannels    []string
	HTTPClient         *http.Client
	WSConfig           WSConfig
	ReconnectBaseDelay time.Duration
	ReconnectMaxDelay  time.Duration
	Logger             *slog.Logger
}

// DiscordConnector implements IntakeConnector over the Discord Gateway
// WebSocket (v10) and REST message callbacks.
type DiscordConnector struct {
	name               string
	botToken           string
	apiBaseURL         *url.URL
	gatewayURL         string
	intents            int
	defaultWorkClass   string
	defaultTrigger     workclass.Trigger
	allowedChannels    []string
	httpClient         *http.Client
	wsConfig           WSConfig
	reconnectBaseDelay time.Duration
	reconnectMaxDelay  time.Duration
	log                *slog.Logger
	redactor           *secretRedactor

	mu        sync.RWMutex
	botUserID string
}

// NewDiscordConnector validates cfg and constructs a DiscordConnector.
func NewDiscordConnector(cfg DiscordConfig) (*DiscordConnector, error) {
	botTok, err := resolveSecret(cfg.BotToken, cfg.BotTokenFile)
	if err != nil {
		return nil, fmt.Errorf("discord bot token: %w", err)
	}
	if botTok == "" {
		return nil, errors.New("discord bot_token or bot_token_file is required")
	}

	rawAPI := strings.TrimSpace(cfg.APIBaseURL)
	if rawAPI == "" {
		rawAPI = DefaultDiscordAPIBaseURL
	}
	apiURL, err := parseHTTPBaseURL(rawAPI)
	if err != nil {
		return nil, fmt.Errorf("discord api_base_url: %w", err)
	}

	gwURL := strings.TrimSpace(cfg.GatewayURL)
	if gwURL != "" {
		parsedGW, err := url.Parse(gwURL)
		if err != nil || (parsedGW.Scheme != "ws" && parsedGW.Scheme != "wss") || parsedGW.Host == "" {
			return nil, fmt.Errorf("discord gateway_url %q must be a valid ws(s) URL", cfg.GatewayURL)
		}
	}

	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = string(SourceDiscord)
	}
	intents := cfg.Intents
	if intents <= 0 {
		intents = DefaultDiscordIntents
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

	return &DiscordConnector{
		name:               name,
		botToken:           botTok,
		apiBaseURL:         apiURL,
		gatewayURL:         gwURL,
		intents:            intents,
		defaultWorkClass:   strings.TrimSpace(cfg.DefaultWorkClass),
		defaultTrigger:     defaultTrigger,
		allowedChannels:    cleanStringList(cfg.AllowedChannels),
		httpClient:         httpClient,
		wsConfig:           cfg.WSConfig,
		reconnectBaseDelay: baseDelay,
		reconnectMaxDelay:  maxDelay,
		log:                log,
		redactor:           newSecretRedactor(botTok),
		botUserID:          strings.TrimSpace(cfg.BotUserID),
	}, nil
}

// Name implements IntakeConnector.
func (c *DiscordConnector) Name() string { return c.name }

// Source implements IntakeConnector.
func (c *DiscordConnector) Source() Source { return SourceDiscord }

// SecretValues returns raw credentials for upstream error/log redaction.
func (c *DiscordConnector) SecretValues() []string {
	if c == nil {
		return nil
	}
	return []string{c.botToken}
}

// Start runs the outbound Discord Gateway WebSocket session loop until ctx is
// canceled.
func (c *DiscordConnector) Start(ctx context.Context, handler IntakeHandlerFunc) error {
	if handler == nil {
		return errors.New("discord connector requires a non-nil intake handler")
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
			c.log.Warn("discord gateway session ended; reconnecting",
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

type discordGatewayPayload struct {
	Op int             `json:"op"`
	D  json.RawMessage `json:"d"`
	S  *int64          `json:"s,omitempty"`
	T  string          `json:"t,omitempty"`
}

type discordHelloData struct {
	HeartbeatInterval int `json:"heartbeat_interval"`
}

type discordReadyData struct {
	SessionID string `json:"session_id"`
	User      struct {
		ID       string `json:"id"`
		Username string `json:"username"`
	} `json:"user"`
}

type discordMessageCreate struct {
	ID        string `json:"id"`
	ChannelID string `json:"channel_id"`
	GuildID   string `json:"guild_id,omitempty"`
	Content   string `json:"content"`
	Author    struct {
		ID       string `json:"id"`
		Username string `json:"username"`
		Bot      bool   `json:"bot,omitempty"`
	} `json:"author"`
	Mentions []struct {
		ID string `json:"id"`
	} `json:"mentions,omitempty"`
	MessageReference *struct {
		MessageID string `json:"message_id,omitempty"`
		ChannelID string `json:"channel_id,omitempty"`
	} `json:"message_reference,omitempty"`
	Thread *struct {
		ID string `json:"id,omitempty"`
	} `json:"thread,omitempty"`
}

func (c *DiscordConnector) runSession(ctx context.Context, handler IntakeHandlerFunc) error {
	gwURL, err := c.resolveGatewayURL(ctx)
	if err != nil {
		return err
	}
	ws, err := DialWS(ctx, gwURL, c.wsConfig)
	if err != nil {
		return fmt.Errorf("discord gateway dial: %w", err)
	}
	defer func() { _ = ws.Close(WSCloseNormalClosure, "shutdown") }()

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()

	var (
		hasSeq    atomic.Bool
		lastSeq   atomic.Int64
		hbStarted bool
		hbWG      sync.WaitGroup
	)
	defer func() {
		sessionCancel()
		hbWG.Wait()
	}()

	sendHeartbeat := func(hctx context.Context) error {
		var seqVal any
		if hasSeq.Load() {
			seqVal = lastSeq.Load()
		}
		return ws.WriteJSON(hctx, map[string]any{
			"op": discordOpHeartbeat,
			"d":  seqVal,
		})
	}

	c.log.Info("discord gateway connected", slog.String("connector", c.name))

	for {
		msgType, raw, err := ws.ReadMessage(sessionCtx)
		if err != nil {
			return err
		}
		if msgType != WSTextMessage && msgType != WSBinaryMessage {
			continue
		}

		var frame discordGatewayPayload
		if err := json.Unmarshal(raw, &frame); err != nil {
			c.log.Warn("discord gateway malformed frame",
				slog.String("connector", c.name),
				slog.String("error", err.Error()))
			continue
		}
		if frame.S != nil {
			lastSeq.Store(*frame.S)
			hasSeq.Store(true)
		}

		switch frame.Op {
		case discordOpHello:
			var hello discordHelloData
			if err := json.Unmarshal(frame.D, &hello); err != nil {
				return fmt.Errorf("discord gateway decode hello: %w", err)
			}
			interval := time.Duration(hello.HeartbeatInterval) * time.Millisecond
			if interval <= 0 {
				interval = discordDefaultHeartbeatDelay
			} else if interval < discordMinHeartbeatInterval {
				interval = discordMinHeartbeatInterval
			}

			if !hbStarted {
				hbStarted = true
				hbWG.Add(1)
				go func(d time.Duration) {
					defer hbWG.Done()
					ticker := time.NewTicker(d)
					defer ticker.Stop()
					for {
						select {
						case <-sessionCtx.Done():
							return
						case <-ticker.C:
							if err := sendHeartbeat(sessionCtx); err != nil {
								return
							}
						}
					}
				}(interval)
			}

			identify := map[string]any{
				"op": discordOpIdentify,
				"d": map[string]any{
					"token":   c.botToken,
					"intents": c.intents,
					"properties": map[string]string{
						"os":      "linux",
						"browser": "workstream-intake",
						"device":  "workstream-intake",
					},
				},
			}
			if err := ws.WriteJSON(sessionCtx, identify); err != nil {
				return fmt.Errorf("discord gateway identify: %w", err)
			}

		case discordOpHeartbeat:
			if err := sendHeartbeat(sessionCtx); err != nil {
				return fmt.Errorf("discord gateway heartbeat reply: %w", err)
			}

		case discordOpHeartbeatACK:
			// Heartbeat acknowledged.

		case discordOpReconnect, discordOpInvalidSession:
			c.log.Info("discord gateway reconnect requested",
				slog.String("connector", c.name),
				slog.Int("op", frame.Op))
			return nil

		case discordOpDispatch:
			c.handleDispatch(sessionCtx, frame.T, frame.D, handler)
		}
	}
}

func (c *DiscordConnector) resolveGatewayURL(ctx context.Context) (string, error) {
	if c.gatewayURL != "" {
		return ensureDiscordGatewayQuery(c.gatewayURL)
	}
	u := *c.apiBaseURL
	u.Path = strings.TrimRight(c.apiBaseURL.Path, "/") + "/gateway/bot"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), http.NoBody)
	if err != nil {
		return "", fmt.Errorf("build discord gateway/bot request: %w", err)
	}
	req.Header.Set("Authorization", "Bot "+c.botToken)
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", errors.New(c.redactor.scrub(fmt.Sprintf("discord gateway/bot failed: %v", err)))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", errors.New(c.redactor.scrub(fmt.Sprintf("read discord gateway/bot response: %v", err)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("discord gateway/bot returned HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", fmt.Errorf("decode discord gateway/bot response: %w", err)
	}
	if strings.TrimSpace(parsed.URL) == "" {
		return "", errors.New("discord gateway/bot response missing url")
	}
	return ensureDiscordGatewayQuery(parsed.URL)
}

func ensureDiscordGatewayQuery(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", fmt.Errorf("parse discord gateway url: %w", err)
	}
	if (u.Scheme != "ws" && u.Scheme != "wss") || u.Host == "" {
		return "", fmt.Errorf("discord gateway url %q must be ws or wss", raw)
	}
	q := u.Query()
	if q.Get("v") == "" {
		q.Set("v", "10")
	}
	if q.Get("encoding") == "" {
		q.Set("encoding", "json")
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (c *DiscordConnector) handleDispatch(ctx context.Context, eventType string, data json.RawMessage, handler IntakeHandlerFunc) {
	switch eventType {
	case "READY":
		var ready discordReadyData
		if err := json.Unmarshal(data, &ready); err != nil {
			return
		}
		if id := strings.TrimSpace(ready.User.ID); id != "" {
			c.mu.Lock()
			if c.botUserID == "" {
				c.botUserID = id
			}
			c.mu.Unlock()
		}
		c.log.Info("discord gateway ready",
			slog.String("connector", c.name),
			slog.String("bot_user_id", ready.User.ID))

	case "MESSAGE_CREATE":
		var msg discordMessageCreate
		if err := json.Unmarshal(data, &msg); err != nil {
			c.log.Warn("discord message decode failed",
				slog.String("connector", c.name),
				slog.String("error", err.Error()))
			return
		}
		c.handleMessageCreate(ctx, msg, handler)
	}
}

func (c *DiscordConnector) handleMessageCreate(ctx context.Context, msg discordMessageCreate, handler IntakeHandlerFunc) {
	c.mu.RLock()
	botID := c.botUserID
	c.mu.RUnlock()

	if msg.Author.Bot {
		return
	}
	if botID != "" && msg.Author.ID == botID {
		return
	}
	if len(c.allowedChannels) > 0 && !slices.Contains(c.allowedChannels, msg.ChannelID) {
		return
	}

	isDM := strings.TrimSpace(msg.GuildID) == ""
	mentioned := isDM
	if !mentioned && botID != "" {
		for _, m := range msg.Mentions {
			if m.ID == botID {
				mentioned = true
				break
			}
		}
		if !mentioned && (strings.Contains(msg.Content, "<@"+botID+">") || strings.Contains(msg.Content, "<@!"+botID+">")) {
			mentioned = true
		}
	}
	if !mentioned {
		return
	}

	dir := ParseMentionDirective(msg.Content)
	wcID := firstNonEmpty(dir.WorkClassID, c.defaultWorkClass)
	trigger := dir.Trigger
	if trigger == "" {
		trigger = c.defaultTrigger
	}

	var threadID string
	if msg.Thread != nil && strings.TrimSpace(msg.Thread.ID) != "" {
		threadID = strings.TrimSpace(msg.Thread.ID)
	} else if msg.MessageReference != nil && strings.TrimSpace(msg.MessageReference.MessageID) != "" {
		threadID = strings.TrimSpace(msg.MessageReference.MessageID)
	} else {
		threadID = strings.TrimSpace(msg.ID)
	}

	req := InboundRequest{
		Source:      SourceDiscord,
		Connector:   c.name,
		Trigger:     trigger,
		WorkClassID: wcID,
		Title:       dir.Title,
		Description: dir.Description,
		Body:        msg.Content,
		Repo:        dir.Repo,
		ActorID:     msg.Author.ID,
		ActorName:   msg.Author.Username,
		Thread: ThreadRef{
			Source:    SourceDiscord,
			ChannelID: msg.ChannelID,
			ThreadID:  threadID,
			MessageID: msg.ID,
			GuildID:   msg.GuildID,
		},
		ExternalEventID: msg.ID,
		ReceivedAt:      time.Now().UTC(),
	}

	if _, err := handler(ctx, req); err != nil {
		c.log.Info("discord intake request rejected",
			slog.String("connector", c.name),
			slog.String("channel_id", msg.ChannelID),
			slog.String("thread_id", threadID),
			slog.String("error", c.redactor.scrub(err.Error())))
	}
}

// PostStatus posts a thread/reply status callback to Discord over outbound HTTPS.
func (c *DiscordConnector) PostStatus(ctx context.Context, cb StatusCallback) error {
	if c == nil {
		return errors.New("discord connector is nil")
	}
	channelID := strings.TrimSpace(cb.Thread.ChannelID)
	if channelID == "" {
		return errors.New("discord callback requires thread.channel_id")
	}
	if strings.Contains(channelID, "..") || strings.ContainsAny(channelID, `/\?#%`+" \t\r\n") {
		return fmt.Errorf("discord callback invalid channel_id %q", channelID)
	}

	u := *c.apiBaseURL
	u.Path = strings.TrimRight(c.apiBaseURL.Path, "/") + "/channels/" + url.PathEscape(channelID) + "/messages"

	payload := map[string]any{
		"content": FormatStatusMessage(cb),
	}
	if refID := firstNonEmpty(cb.Thread.MessageID, cb.Thread.ThreadID); refID != "" {
		payload["message_reference"] = map[string]any{
			"message_id":         refID,
			"fail_if_not_exists": false,
		}
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal discord message: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build discord message request: %w", err)
	}
	req.Header.Set("Authorization", "Bot "+c.botToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return errors.New(c.redactor.scrub(fmt.Sprintf("discord callback failed: %v", err)))
	}
	defer func() { _ = resp.Body.Close() }()

	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("discord callback returned HTTP %d", resp.StatusCode)
	}
	return nil
}
