package bailian

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// StreamChat forwards only public text deltas. A broken connection must never
// turn a partial answer into a completed summary.
func (c *Client) StreamChat(ctx context.Context, req any, emit func(string) error) error {
	body, err := c.open(ctx, req)
	if err != nil {
		return err
	}
	defer body.Close()
	return readStream(body, emit)
}

func readStream(body io.Reader, emit func(string) error) error {
	scanner := bufio.NewScanner(io.LimitReader(body, 2<<20))
	var hasText bool
	for scanner.Scan() {
		data, ok := strings.CutPrefix(scanner.Text(), "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			if hasText {
				return nil
			}
			break
		}
		var chunk struct {
			Error   json.RawMessage
			Choices []struct {
				Delta        struct{ Content string }
				FinishReason string `json:"finish_reason"`
			}
		}
		if json.Unmarshal([]byte(data), &chunk) != nil || chunk.Error != nil {
			return errors.New("bailian: invalid stream")
		}
		if len(chunk.Choices) == 0 {
			continue
		} // usage
		choice := chunk.Choices[0]
		if choice.FinishReason != "" && choice.FinishReason != "stop" {
			return errors.New("bailian: incomplete generation")
		}
		if text := choice.Delta.Content; text != "" {
			if err := emit(text); err != nil {
				return err
			}
			hasText = hasText || strings.TrimSpace(text) != ""
		}
	}
	return errors.New("bailian: incomplete stream")
}
