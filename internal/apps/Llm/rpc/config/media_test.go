package config

import (
	"testing"

	"github.com/zeromicro/go-zero/core/conf"
)

func TestSuggestionConfig(t *testing.T) {
	const base = "Name: llm.rpc\nListenOn: 0.0.0.0:10004\nMedia:\n  Endpoint: https://example.org/chat/completions\nLlm:\n  SuggestLlmProvider:\n"
	for _, tc := range []struct{ body, want string }{
		{"    BailianModel: qwen-flash\n", "qwen-flash"},
		{"    Model: doubao-old\n    BaseURL: https://example.invalid\n    ApiKey: obsolete\n", ""},
	} {
		var cfg Config
		if err := conf.LoadFromYamlBytes([]byte(base+tc.body), &cfg); err != nil {
			t.Fatal(err)
		}
		c := cfg.Llm.SuggestLlmProvider
		if c == nil || c.BailianModel != tc.want || c.Timeout != 30 {
			t.Fatal("invalid suggestion configuration")
		}
	}
}

func TestMediaOnlyAndLegacy(t *testing.T) {
	const base = "Name: llm.rpc\nListenOn: 0.0.0.0:10004\n"
	for _, body := range []string{
		"Media:\n  Sessions: ['*']\n  NatsURL: nats://localhost:4222\n  MongoURI: mongodb://localhost\n  Workers: 1\n  Endpoint: https://example.org/chat/completions\n  VisionModel: qwen3.5-flash\n  SpeechModel: qwen3-asr-flash\n  ImageBucket: {Region: cn-test, BucketName: image-bucket, Dir: chat/}\n  AudioBucket: {Region: cn-test, BucketName: file-bucket, Dir: files/}\n",
		"Llm:\n  SuggestLlmProvider:\n    BaseURL: https://example.org\n    ApiKey: test\n    Model: test\n    Prompt: example\n    Timeout: 30\n",
		"Llm:\n  SuggestLlmProvider:\n    BaseURL: https://example.org\n    ApiKey: test\n    Model: test\n",
	} {
		var cfg Config
		if err := conf.LoadFromYamlBytes([]byte(base+body), &cfg); err != nil {
			t.Fatal(err)
		}
		if (cfg.Media.SpeechModel == "") != (cfg.Llm.SuggestLlmProvider != nil) {
			t.Fatal("expected exactly one configured feature")
		}
	}
}
