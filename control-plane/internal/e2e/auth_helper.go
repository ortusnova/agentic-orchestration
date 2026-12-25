package e2e

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"strings"
)

// ActorAuth holds authenticated credentials (session cookie or bearer token)
// for one RBAC persona during an E2E run.
type ActorAuth struct {
	Role        string
	Cookie      string
	BearerToken string
	Origin      string
	Email       string
}

// HasDistinctActors reports whether a and b represent distinct authenticated
// identities (differing non-empty session cookies or differing non-empty bearer
// tokens) rather than the same shared fallback bearer token.
func HasDistinctActors(a, b *ActorAuth) bool {
	if a == nil || b == nil {
		return false
	}
	if a.Cookie != "" && b.Cookie != "" && a.Cookie != b.Cookie {
		return true
	}
	if a.BearerToken != "" && b.BearerToken != "" && a.BearerToken != b.BearerToken {
		return true
	}
	return false
}

func (a *ActorAuth) applyHeaders(hdrs map[string]string, method string) {
	if a == nil {
		return
	}
	if a.BearerToken != "" {
		hdrs["Authorization"] = "Bearer " + a.BearerToken
	}
	if a.Cookie != "" {
		hdrs["Cookie"] = "workbench_session=" + a.Cookie
		if isMutatingHTTP(method) && a.Origin != "" {
			if _, exists := hdrs["Origin"]; !exists {
				hdrs["Origin"] = a.Origin
			}
		}
	}
}

func (a *ActorAuth) aoAuthArgs() []string {
	if a == nil {
		return nil
	}
	var args []string
	if a.BearerToken != "" {
		args = append(args, "--token", a.BearerToken)
	}
	if a.Cookie != "" {
		args = append(args, "--cookie", a.Cookie)
		if a.Origin != "" {
			args = append(args, "--header", "Origin:"+a.Origin)
		}
	}
	return args
}

func isMutatingHTTP(method string) bool {
	switch strings.ToUpper(strings.TrimSpace(method)) {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

// ResolveActor returns cached or newly acquired credentials for role
// ("operator", "planner", "approver", or "control").
func (r *Runner) ResolveActor(ctx context.Context, role string) (*ActorAuth, error) {
	role = strings.ToLower(strings.TrimSpace(role))
	r.authMu.Lock()
	if cached, ok := r.actorCache[role]; ok {
		r.authMu.Unlock()
		return cached, nil
	}
	r.authMu.Unlock()

	var actor *ActorAuth
	switch role {
	case "intake":
		if r.eventIntakeToken != "" {
			actor = &ActorAuth{Role: "intake", BearerToken: r.eventIntakeToken, Origin: originOfURL(r.cfg.ControlURL)}
		} else {
			return r.ResolveActor(ctx, "control")
		}
	case "control":
		tok := firstNonEmptyStr(r.controlToken, r.approverToken, r.operatorToken)
		if tok != "" {
			actor = &ActorAuth{Role: "control", BearerToken: tok, Origin: originOfURL(r.cfg.ControlURL)}
		} else if r.cfg.AuthMode == "oidc" {
			var err error
			actor, err = r.ResolveActor(ctx, "approver")
			if err != nil {
				return nil, err
			}
		} else {
			return nil, errors.New("no control/approver/operator token configured for control role")
		}
	case "operator", "planner", "approver", "approver-b", "operator-b":
		if r.cfg.AuthMode == "bearer" {
			var tok string
			switch role {
			case "operator", "operator-b":
				tok = firstNonEmptyStr(r.operatorToken, r.approverToken, r.controlToken)
			case "planner":
				tok = firstNonEmptyStr(r.approverToken, r.operatorToken, r.controlToken)
			case "approver", "approver-b":
				tok = firstNonEmptyStr(r.approverToken, r.controlToken)
			}
			if tok == "" {
				return nil, fmt.Errorf("bearer auth mode requires token file for role %q", role)
			}
			actor = &ActorAuth{Role: role, BearerToken: tok, Origin: originOfURL(r.cfg.ControlURL)}
		} else {
			email, pass := r.credentialsForRole(role)
			a, _, err := DexPKCELogin(ctx, r.client, r.cfg.ControlURL, email, pass)
			if err != nil {
				return nil, fmt.Errorf("dex PKCE login for %s (%s): %w", role, email, err)
			}
			a.Role = role
			actor = a
		}
	default:
		return nil, fmt.Errorf("unknown actor role %q", role)
	}

	r.authMu.Lock()
	r.actorCache[role] = actor
	r.authMu.Unlock()
	return actor, nil
}

func (r *Runner) credentialsForRole(role string) (email, password string) {
	switch role {
	case "operator":
		return r.cfg.OperatorEmail, r.cfg.OperatorPassword
	case "planner":
		return r.cfg.PlannerEmail, r.cfg.PlannerPassword
	case "approver-b":
		return r.cfg.TenantBApproverEmail, r.cfg.TenantBApproverPassword
	case "operator-b":
		return r.cfg.TenantBOperatorEmail, r.cfg.TenantBOperatorPassword
	default:
		return r.cfg.ApproverEmail, r.cfg.ApproverPassword
	}
}

type htmlForm struct {
	Action string
	Method string
	Fields map[string]string
}

var (
	reFormTag      = regexp.MustCompile(`(?is)<form\b([^>]*)>(.*?)</form>`)
	reInputTag     = regexp.MustCompile(`(?is)<input\b([^>]*)/?>`)
	reAnchorTag    = regexp.MustCompile(`(?is)<a\b[^>]*href=["']([^"']+)["'][^>]*>`)
	reAttrAction   = regexp.MustCompile(`(?i)\baction=["']([^"']*)["']`)
	reAttrMethod   = regexp.MustCompile(`(?i)\bmethod=["']([^"']*)["']`)
	reAttrName     = regexp.MustCompile(`(?i)\bname=["']([^"']*)["']`)
	reAttrValue    = regexp.MustCompile(`(?i)\bvalue=["']([^"']*)["']`)
	reAttrType     = regexp.MustCompile(`(?i)\btype=["']([^"']*)["']`)
	reScriptSrc    = regexp.MustCompile(`(?i)<(?:script|link)\b[^>]*(?:src|href)=["']([^"']+\.(?:js|css|mjs)(?:\?[^"']*)?)["']`)
	reAssetSrcPath = regexp.MustCompile(`(?i)["'](/(?:_app|assets)/[^"'\s<>]+\.(?:js|css))["']`)
)

func parseHTMLForms(body string) []htmlForm {
	matches := reFormTag.FindAllStringSubmatch(body, -1)
	forms := make([]htmlForm, 0, len(matches))
	for _, m := range matches {
		attrs := m[1]
		inner := m[2]
		f := htmlForm{
			Method: http.MethodPost,
			Fields: map[string]string{},
		}
		if am := reAttrAction.FindStringSubmatch(attrs); len(am) == 2 {
			f.Action = html.UnescapeString(strings.TrimSpace(am[1]))
		}
		if mm := reAttrMethod.FindStringSubmatch(attrs); len(mm) == 2 && strings.TrimSpace(mm[1]) != "" {
			f.Method = strings.ToUpper(strings.TrimSpace(mm[1]))
		}
		for _, inp := range reInputTag.FindAllStringSubmatch(inner, -1) {
			inAttrs := inp[1]
			nm := reAttrName.FindStringSubmatch(inAttrs)
			if len(nm) != 2 || strings.TrimSpace(nm[1]) == "" {
				continue
			}
			name := html.UnescapeString(strings.TrimSpace(nm[1]))
			val := ""
			if vm := reAttrValue.FindStringSubmatch(inAttrs); len(vm) == 2 {
				val = html.UnescapeString(vm[1])
			}
			inType := ""
			if tm := reAttrType.FindStringSubmatch(inAttrs); len(tm) == 2 {
				inType = strings.ToLower(strings.TrimSpace(tm[1]))
			}
			if inType == "submit" && val != "" {
				if _, exists := f.Fields[name]; !exists {
					f.Fields[name] = val
				}
				continue
			}
			f.Fields[name] = val
		}
		forms = append(forms, f)
	}
	return forms
}

func resolveRelativeURL(base *url.URL, ref string) (string, error) {
	if strings.TrimSpace(ref) == "" {
		return base.String(), nil
	}
	rel, err := url.Parse(strings.TrimSpace(ref))
	if err != nil {
		return "", err
	}
	return base.ResolveReference(rel).String(), nil
}

func findLocalConnectorLink(body string) string {
	for _, m := range reAnchorTag.FindAllStringSubmatch(body, -1) {
		href := html.UnescapeString(strings.TrimSpace(m[1]))
		if strings.Contains(href, "/auth/local") {
			return href
		}
	}
	return ""
}

func newBrowserClient(base *http.Client) (*http.Client, *cookiejar.Jar, error) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, nil, err
	}
	hc := &http.Client{
		Jar:     jar,
		Timeout: base.Timeout,
	}
	if base != nil {
		hc.Transport = base.Transport
	}
	return hc, jar, nil
}

// DexPKCELogin drives a real browser Authorization Code + PKCE login through
// `GET {controlURL}/api/auth/login`, Dex's local connector login and consent
// forms, and `GET {controlURL}/api/auth/callback`. It returns the verified
// ActorAuth holding the `workbench_session` cookie and all Set-Cookie headers
// observed from the control plane callback.
func DexPKCELogin(ctx context.Context, baseClient *http.Client, controlURL, email, password string) (*ActorAuth, []*http.Cookie, error) {
	browser, jar, err := newBrowserClient(baseClient)
	if err != nil {
		return nil, nil, err
	}

	var callbackCookies []*http.Cookie
	controlOrigin := originOfURL(controlURL)
	browser.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 20 {
			return errors.New("stopped after 20 redirects during OIDC login")
		}
		if req.Response != nil && originOfURL(req.Response.Request.URL.String()) == controlOrigin {
			callbackCookies = append(callbackCookies, req.Response.Cookies()...)
		}
		return nil
	}

	curURL := strings.TrimRight(controlURL, "/") + "/api/auth/login"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, curURL, http.NoBody)
	if err != nil {
		return nil, nil, err
	}
	resp, err := browser.Do(req) // #nosec G704 -- operator-configured E2E control plane URL
	if err != nil {
		return nil, nil, fmt.Errorf("GET /api/auth/login: %w", err)
	}
	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, nil, fmt.Errorf("read login page: %w", readErr)
	}
	if originOfURL(resp.Request.URL.String()) == controlOrigin {
		callbackCookies = append(callbackCookies, resp.Cookies()...)
	}

	body := string(bodyBytes)
	finalURL := resp.Request.URL

	// Drive up to 6 interactive Dex steps (connector select -> login -> approval).
	for range 6 {
		if originOfURL(finalURL.String()) == controlOrigin {
			if strings.Contains(finalURL.String(), "error=") {
				return nil, callbackCookies, fmt.Errorf("OIDC callback failed: redirected to %s", finalURL.String())
			}
			break
		}

		forms := parseHTMLForms(body)
		if len(forms) == 0 {
			if link := findLocalConnectorLink(body); link != "" {
				nextURL, rerr := resolveRelativeURL(finalURL, link)
				if rerr != nil {
					return nil, callbackCookies, rerr
				}
				getReq, gerr := http.NewRequestWithContext(ctx, http.MethodGet, nextURL, http.NoBody)
				if gerr != nil {
					return nil, callbackCookies, gerr
				}
				getResp, derr := browser.Do(getReq) // #nosec G704 -- following Dex login connector redirect
				if derr != nil {
					return nil, callbackCookies, fmt.Errorf("follow Dex local connector: %w", derr)
				}
				b, rerr2 := io.ReadAll(io.LimitReader(getResp.Body, 2<<20))
				_ = getResp.Body.Close()
				if rerr2 != nil {
					return nil, callbackCookies, rerr2
				}
				body = string(b)
				finalURL = getResp.Request.URL
				continue
			}
			return nil, callbackCookies, fmt.Errorf("unexpected non-form page at %s (HTTP %d)", finalURL.String(), resp.StatusCode)
		}

		// Pick the login or approval form.
		chosen, values := chooseDexForm(forms, email, password, "")
		actionURL, rerr := resolveRelativeURL(finalURL, chosen.Action)
		if rerr != nil {
			return nil, callbackCookies, rerr
		}
		postReq, perr := http.NewRequestWithContext(ctx, http.MethodPost, actionURL, strings.NewReader(values.Encode()))
		if perr != nil {
			return nil, callbackCookies, perr
		}
		postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		postResp, derr := browser.Do(postReq) // #nosec G704 -- submitting Dex OIDC login/consent form
		if derr != nil {
			return nil, callbackCookies, fmt.Errorf("submit Dex form at %s: %w", actionURL, derr)
		}
		b, rerr2 := io.ReadAll(io.LimitReader(postResp.Body, 2<<20))
		_ = postResp.Body.Close()
		if rerr2 != nil {
			return nil, callbackCookies, rerr2
		}
		if originOfURL(postResp.Request.URL.String()) == controlOrigin {
			callbackCookies = append(callbackCookies, postResp.Cookies()...)
		}
		body = string(b)
		finalURL = postResp.Request.URL
		resp = postResp
	}

	parsedControl, err := url.Parse(controlURL)
	if err != nil {
		return nil, callbackCookies, err
	}
	var sessionCookie string
	for _, c := range jar.Cookies(parsedControl) {
		if c.Name == "workbench_session" && strings.TrimSpace(c.Value) != "" {
			sessionCookie = c.Value
			break
		}
	}
	if sessionCookie == "" {
		for _, c := range callbackCookies {
			if c.Name == "workbench_session" && strings.TrimSpace(c.Value) != "" {
				sessionCookie = c.Value
				break
			}
		}
	}
	if sessionCookie == "" {
		return nil, callbackCookies, fmt.Errorf("dex PKCE login did not issue workbench_session cookie (final URL: %s)", finalURL.String())
	}

	return &ActorAuth{
		Cookie: sessionCookie,
		Origin: controlOrigin,
		Email:  email,
	}, callbackCookies, nil
}

// DexApproveDevice drives Dex's RFC 8628 device verification page, submitting
// the user_code (if prompted), logging in with email/password, and approving
// consent so the polling `ao login --flow device` succeeds.
func DexApproveDevice(ctx context.Context, baseClient *http.Client, verifyURL, userCode, email, password string) error {
	browser, _, err := newBrowserClient(baseClient)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, verifyURL, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := browser.Do(req) // #nosec G704 -- Dex verification_uri from device authorization response
	if err != nil {
		return fmt.Errorf("GET device verify URL: %w", err)
	}
	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return readErr
	}
	body := string(bodyBytes)
	finalURL := resp.Request.URL

	for step := range 8 {
		low := strings.ToLower(body)
		if strings.Contains(low, "login successful") ||
			strings.Contains(low, "device authorized") ||
			strings.Contains(low, "you may now close") ||
			strings.Contains(low, "successfully authenticated") {
			return nil
		}

		forms := parseHTMLForms(body)
		if len(forms) == 0 {
			if link := findLocalConnectorLink(body); link != "" {
				nextURL, rerr := resolveRelativeURL(finalURL, link)
				if rerr != nil {
					return rerr
				}
				getReq, gerr := http.NewRequestWithContext(ctx, http.MethodGet, nextURL, http.NoBody)
				if gerr != nil {
					return gerr
				}
				getResp, derr := browser.Do(getReq) // #nosec G704 -- following Dex connector link
				if derr != nil {
					return derr
				}
				b, rerr2 := io.ReadAll(io.LimitReader(getResp.Body, 2<<20))
				_ = getResp.Body.Close()
				if rerr2 != nil {
					return rerr2
				}
				body = string(b)
				finalURL = getResp.Request.URL
				continue
			}
			// If HTTP 200 with no forms after approval, consider device authorization complete.
			if resp.StatusCode == http.StatusOK && step > 0 {
				return nil
			}
			return fmt.Errorf("unexpected Dex device page without form at %s (HTTP %d)", finalURL.String(), resp.StatusCode)
		}

		chosen, values := chooseDexForm(forms, email, password, userCode)
		actionURL, rerr := resolveRelativeURL(finalURL, chosen.Action)
		if rerr != nil {
			return rerr
		}
		postReq, perr := http.NewRequestWithContext(ctx, http.MethodPost, actionURL, strings.NewReader(values.Encode()))
		if perr != nil {
			return perr
		}
		postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		postResp, derr := browser.Do(postReq) // #nosec G704 -- submitting Dex device/login/approval form
		if derr != nil {
			return fmt.Errorf("POST Dex device form at %s: %w", actionURL, derr)
		}
		b, rerr2 := io.ReadAll(io.LimitReader(postResp.Body, 2<<20))
		_ = postResp.Body.Close()
		if rerr2 != nil {
			return rerr2
		}
		body = string(b)
		finalURL = postResp.Request.URL
		resp = postResp
	}
	return nil
}

func chooseDexForm(forms []htmlForm, email, password, userCode string) (htmlForm, url.Values) {
	// Prefer a form containing approval=approve when multiple forms exist (approve vs deny).
	for _, f := range forms {
		if strings.EqualFold(f.Fields["approval"], "approve") {
			vals := url.Values{}
			for k, v := range f.Fields {
				vals.Set(k, v)
			}
			vals.Set("approval", "approve")
			return f, vals
		}
	}
	// Prefer a login form (with login/username + password fields).
	for _, f := range forms {
		_, hasLogin := f.Fields["login"]
		_, hasPass := f.Fields["password"]
		if hasLogin || hasPass {
			vals := url.Values{}
			for k, v := range f.Fields {
				vals.Set(k, v)
			}
			vals.Set("login", email)
			vals.Set("password", password)
			return f, vals
		}
	}
	// Prefer a device user_code form.
	for _, f := range forms {
		if _, hasCode := f.Fields["user_code"]; hasCode {
			vals := url.Values{}
			for k, v := range f.Fields {
				vals.Set(k, v)
			}
			if userCode != "" {
				vals.Set("user_code", userCode)
			}
			return f, vals
		}
	}
	// Default: submit first form with its hidden inputs plus approval=approve if req is present.
	chosen := forms[0]
	vals := url.Values{}
	for k, v := range chosen.Fields {
		vals.Set(k, v)
	}
	if _, hasReq := chosen.Fields["req"]; hasReq && vals.Get("approval") == "" {
		vals.Set("approval", "approve")
	}
	return chosen, vals
}
