package copilot

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// LLM is a chat model behind some API.
type LLM interface {
	Complete(ctx context.Context, system, user string, maxTokens int) (text string, inTok, outTok int, err error)
	Name() string
}

// ---------------- AWS Bedrock (Converse API, SigV4 signed, stdlib only) ----------------

type Bedrock struct {
	Region, Model string
	HC            *http.Client
}

func (b *Bedrock) Name() string { return "bedrock:" + b.Model }

func (b *Bedrock) Complete(ctx context.Context, system, user string, maxTokens int) (string, int, int, error) {
	akid, secret, token := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), os.Getenv("AWS_SESSION_TOKEN")
	if akid == "" || secret == "" {
		return "", 0, 0, errors.New("no AWS credentials in environment")
	}
	body, _ := json.Marshal(map[string]any{
		"system":          []map[string]string{{"text": system}},
		"messages":        []map[string]any{{"role": "user", "content": []map[string]string{{"text": user}}}},
		"inferenceConfig": map[string]any{"maxTokens": maxTokens, "temperature": 0},
	})
	host := "bedrock-runtime." + b.Region + ".amazonaws.com"
	u := &url.URL{Scheme: "https", Host: host, Path: "/model/" + b.Model + "/converse",
		RawPath: "/model/" + url.PathEscape(b.Model) + "/converse"}
	req, _ := http.NewRequestWithContext(ctx, "POST", u.String(), bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	signV4(req, body, b.Region, "bedrock", akid, secret, token, time.Now())
	hc := b.HC
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", 0, 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return "", 0, 0, fmt.Errorf("bedrock %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}
	var out struct {
		Output struct {
			Message struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		} `json:"output"`
		Usage struct {
			In  int `json:"inputTokens"`
			Out int `json:"outputTokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", 0, 0, err
	}
	var sb strings.Builder
	for _, c := range out.Output.Message.Content {
		sb.WriteString(c.Text)
	}
	return sb.String(), out.Usage.In, out.Usage.Out, nil
}

// signV4 adds AWS Signature Version 4 headers to req.
func signV4(req *http.Request, body []byte, region, service, akid, secret, token string, now time.Time) {
	amzDate := now.UTC().Format("20060102T150405Z")
	date := amzDate[:8]
	req.Header.Set("X-Amz-Date", amzDate)
	if token != "" {
		req.Header.Set("X-Amz-Security-Token", token)
	}
	hdrs := map[string]string{"host": req.URL.Host, "x-amz-date": amzDate}
	if ct := req.Header.Get("Content-Type"); ct != "" {
		hdrs["content-type"] = ct
	}
	if token != "" {
		hdrs["x-amz-security-token"] = token
	}
	names := make([]string, 0, len(hdrs))
	for k := range hdrs {
		names = append(names, k)
	}
	sortStrings(names)
	var canonHdrs strings.Builder
	for _, k := range names {
		canonHdrs.WriteString(k + ":" + strings.TrimSpace(hdrs[k]) + "\n")
	}
	signed := strings.Join(names, ";")
	// Non-S3 services expect every path segment URI-encoded twice in the
	// canonical request; the request itself carries it encoded once.
	segs := strings.Split(req.URL.EscapedPath(), "/")
	for i, s := range segs {
		segs[i] = awsEscape(s)
	}
	ph := sha256.Sum256(body)
	canon := strings.Join([]string{req.Method, strings.Join(segs, "/"), req.URL.RawQuery, canonHdrs.String(), signed, hex.EncodeToString(ph[:])}, "\n")
	scope := date + "/" + region + "/" + service + "/aws4_request"
	ch := sha256.Sum256([]byte(canon))
	sts := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(ch[:])
	k := hmacSHA([]byte("AWS4"+secret), date)
	k = hmacSHA(k, region)
	k = hmacSHA(k, service)
	k = hmacSHA(k, "aws4_request")
	sig := hex.EncodeToString(hmacSHA(k, sts))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+akid+"/"+scope+", SignedHeaders="+signed+", Signature="+sig)
}

func hmacSHA(key []byte, s string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(s))
	return h.Sum(nil)
}

func awsEscape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func sortStrings(a []string) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// ---------------- Anthropic Messages API ----------------

type Anthropic struct {
	Model string
	HC    *http.Client
}

func (a *Anthropic) Name() string { return "anthropic:" + a.Model }

func (a *Anthropic) Complete(ctx context.Context, system, user string, maxTokens int) (string, int, int, error) {
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		return "", 0, 0, errors.New("ANTHROPIC_API_KEY not set")
	}
	body, _ := json.Marshal(map[string]any{"model": a.Model, "max_tokens": maxTokens, "system": system,
		"messages": []map[string]any{{"role": "user", "content": user}}})
	req, _ := http.NewRequestWithContext(ctx, "POST", "https://api.anthropic.com/v1/messages", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", key)
	req.Header.Set("anthropic-version", "2023-06-01")
	hc := a.HC
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", 0, 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return "", 0, 0, fmt.Errorf("anthropic %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}
	var out struct {
		Content []struct {
			Type, Text string
		} `json:"content"`
		Usage struct {
			In  int `json:"input_tokens"`
			Out int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", 0, 0, err
	}
	var sb strings.Builder
	for _, c := range out.Content {
		if c.Type == "text" {
			sb.WriteString(c.Text)
		}
	}
	return sb.String(), out.Usage.In, out.Usage.Out, nil
}

// ---------------- OpenAI-compatible chat endpoint ----------------

// OpenAICompat talks to any /v1/chat/completions server: a self-hosted model
// (mlx_lm.server, llama.cpp, Ollama, vLLM) or a hosted one.
type OpenAICompat struct {
	BaseURL, Model string
	HC             *http.Client
}

func (o *OpenAICompat) Name() string { return "openai-compat:" + o.Model }

func (o *OpenAICompat) Complete(ctx context.Context, system, user string, maxTokens int) (string, int, int, error) {
	body, _ := json.Marshal(map[string]any{"model": o.Model, "max_tokens": maxTokens, "temperature": 0,
		"messages": []map[string]string{{"role": "system", "content": system}, {"role": "user", "content": user}}})
	req, _ := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(o.BaseURL, "/")+"/v1/chat/completions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if k := os.Getenv("OPENAI_API_KEY"); k != "" {
		req.Header.Set("Authorization", "Bearer "+k)
	}
	hc := o.HC
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", 0, 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return "", 0, 0, fmt.Errorf("chat %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			In  int `json:"prompt_tokens"`
			Out int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", 0, 0, err
	}
	if len(out.Choices) == 0 {
		return "", out.Usage.In, out.Usage.Out, errors.New("no choices")
	}
	return out.Choices[0].Message.Content, out.Usage.In, out.Usage.Out, nil
}

// ---------------- test doubles ----------------

// Broken simulates an outage: it waits for Delay (or the context) and fails.
type Broken struct{ Delay time.Duration }

func (b Broken) Name() string { return "broken" }
func (b Broken) Complete(ctx context.Context, _, _ string, _ int) (string, int, int, error) {
	select {
	case <-time.After(b.Delay):
		return "", 0, 0, errors.New("simulated model outage")
	case <-ctx.Done():
		return "", 0, 0, ctx.Err()
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
