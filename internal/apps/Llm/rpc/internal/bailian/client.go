// Package bailian shares the media endpoint and credentials across Llm features.
package bailian

import (
	"bytes"
	"context"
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

type Client struct {
	endpoint, key string
	http          *http.Client
}

func New(endpoint string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || !strings.HasSuffix(u.Path, "/chat/completions") {
		return nil, errors.New("bailian: invalid Media.Endpoint")
	}
	key := strings.TrimSpace(os.Getenv("MEDIA_BAILIAN_API_KEY"))
	if key == "" {
		return nil, errors.New("bailian: missing MEDIA_BAILIAN_API_KEY")
	}
	return &Client{endpoint: endpoint, key: key, http: &http.Client{
		Timeout:       45 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// Chat never returns the request, credentials or upstream error body in errors.
func (c *Client) Chat(ctx context.Context, req any) (string, error) {
	body, err := c.open(ctx, req)
	if err != nil {
		return "", err
	}
	defer body.Close()
	var result struct {
		Choices []struct{ Message struct{ Content string } }
	}
	if json.NewDecoder(io.LimitReader(body, 2<<20)).Decode(&result) != nil || len(result.Choices) == 0 {
		return "", errors.New("bailian: invalid completion")
	}
	text := strings.TrimSpace(result.Choices[0].Message.Content)
	if text == "" {
		return "", errors.New("bailian: empty completion")
	}
	return text, nil
}

func (c *Client) open(ctx context.Context, req any) (io.ReadCloser, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return nil, errors.New("bailian: invalid request")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, errors.New("bailian: invalid endpoint")
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+c.key)
	resp, err := c.http.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("bailian: provider unavailable")
	}

	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("bailian: http %d", resp.StatusCode)
	}
	return resp.Body, nil
}
