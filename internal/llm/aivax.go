package llm

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Client struct {
	Endpoint    string
	APIKey      string
	Model       string
	MaxAttempts int
	HTTPClient  *http.Client
}

const MaxVideoBytes = 20 * 1024 * 1024

type AnalysisResult struct {
	Events []Event `json:"events"`
}

type Event struct {
	Type        string  `json:"type"`
	TimeSeconds float64 `json:"time_seconds"`
	Summary     string  `json:"summary"`
	Confidence  float64 `json:"confidence"`
	Why         string  `json:"why_relevant,omitempty"`
}

func New(endpoint, apiKey, model string, maxAttempts int) (*Client, bool) {
	endpoint = strings.TrimSpace(endpoint)
	apiKey = strings.TrimSpace(apiKey)
	model = strings.TrimSpace(model)
	if endpoint == "" || apiKey == "" || model == "" {
		return nil, false
	}
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	if maxAttempts > 16 {
		maxAttempts = 16
	}

	return &Client{
		Endpoint:    endpoint,
		APIKey:      apiKey,
		Model:       model,
		MaxAttempts: maxAttempts,
		HTTPClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}, true
}

func analysisJSONSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"events": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"type": map[string]any{
							"type": "string",
							"enum": []string{"Entrega", "Animal", "Pessoa", "Alerta"},
						},
						"time_seconds": map[string]any{
							"type":    "number",
							"minimum": 0,
						},
						"summary":      map[string]any{"type": "string"},
						"confidence":   map[string]any{"type": "number"},
						"why_relevant": map[string]any{"type": "string"},
					},
					"required": []string{"type", "time_seconds", "summary", "confidence"},
				},
			},
		},
		"required": []string{"events"},
	}
}

func (c *Client) AnalyzeVideoMP4(ctx context.Context, mp4Path string) (*AnalysisResult, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	f, err := os.Open(mp4Path)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return nil, "", err
	}
	if st.Size() > MaxVideoBytes {
		return nil, "", fmt.Errorf("file too large for LLM: %d bytes", st.Size())
	}

	var b strings.Builder
	b.Grow(int(st.Size()) + 64)
	b.WriteString("data:video/mp4;base64,")
	enc := base64.NewEncoder(base64.StdEncoding, &b)

	buf := make([]byte, 32*1024)
	for {
		select {
		case <-ctx.Done():
			_ = enc.Close()
			return nil, "", ctx.Err()
		default:
		}

		n, rerr := f.Read(buf)
		if n > 0 {
			if _, werr := enc.Write(buf[:n]); werr != nil {
				_ = enc.Close()
				return nil, "", werr
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			_ = enc.Close()
			return nil, "", rerr
		}
	}
	if err := enc.Close(); err != nil {
		return nil, "", err
	}

	dataURI := b.String()

	prompt := strings.Join([]string{
		"You are analyzing a fixed-camera security recording.",
		"Extract only relevant events. Ignore irrelevant motion like a person walking on the sidewalk, distant cars passing, or background noise.",
		"Relevant examples: delivery person approaching/at door/gate, animals in yard, people entering property, suspicious activity, tampering, loitering, climbing, forced entry, package drop-off/pick-up.",
		"For each event, include the approximate time it occurs as 'time_seconds' (seconds since the start of the video).",
		"Return ONLY valid JSON matching this schema:",
		"{\n  \"events\": [\n    {\n      \"type\": \"Entrega\"|\"Animal\"|\"Pessoa\"|\"Alerta\",\n      \"time_seconds\": number,\n      \"summary\": string,\n      \"confidence\": number,\n      \"why_relevant\": string\n    }\n  ]\n}",
		"If no relevant events, return {\"events\":[]}",
	}, "\n")

	reqBody := map[string]any{
		"model":  c.Model,
		"stream": false,
		"response_format": map[string]any{
			"type": "json_schema",
			"json_schema": map[string]any{
				"schema": analysisJSONSchema(),
			},
			"options": map[string]any{
				"max_attempts": c.MaxAttempts,
			},
		},
		"messages": []any{
			map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "text", "text": prompt},
					map[string]any{
						"type": "file",
						"file": map[string]any{
							"filename":  filepath.Base(mp4Path),
							"file_data": dataURI,
						},
					},
				},
			},
		},
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Authorization", "Bearer "+c.APIKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 5*1024*1024))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, string(respBytes), fmt.Errorf("llm request failed: %s", resp.Status)
	}

	// Try OpenAI-compatible response shape first.
	var parsed struct {
		Choices []struct {
			Message struct {
				Content any `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(respBytes, &parsed); err != nil {
		return nil, string(respBytes), err
	}

	contentText := ""
	if len(parsed.Choices) > 0 {
		switch v := parsed.Choices[0].Message.Content.(type) {
		case string:
			contentText = v
		case []any:
			// Some APIs return [{type:text,text:"..."}, ...]
			for _, item := range v {
				m, _ := item.(map[string]any)
				if m == nil {
					continue
				}
				if t, _ := m["type"].(string); t == "text" {
					if txt, _ := m["text"].(string); txt != "" {
						contentText += txt
					}
				}
			}
		}
	}

	contentText = strings.TrimSpace(contentText)
	if contentText == "" {
		return &AnalysisResult{Events: []Event{}}, `{"events":[]}`, nil
	}

	// Content should be JSON.
	var result AnalysisResult
	if err := json.Unmarshal([]byte(contentText), &result); err != nil {
		// Try to salvage by extracting first {...} block.
		start := strings.Index(contentText, "{")
		end := strings.LastIndex(contentText, "}")
		if start >= 0 && end > start {
			if err2 := json.Unmarshal([]byte(contentText[start:end+1]), &result); err2 == nil {
				return &result, contentText, nil
			}
		}
		return nil, contentText, err
	}

	return &result, contentText, nil
}
