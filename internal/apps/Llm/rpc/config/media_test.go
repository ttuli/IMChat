package config

import (
	"github.com/zeromicro/go-zero/core/conf"
	"testing"
)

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
		if cfg.Media.SpeechModel == "" && cfg.Llm.SuggestLlmProvider.Model == "" {
			t.Fatal("no model loaded")
		}
	}
}
