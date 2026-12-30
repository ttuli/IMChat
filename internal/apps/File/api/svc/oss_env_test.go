package svc

import (
	"context"
	"os"
	"testing"

	"IM2/pkg/env"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
)

func TestOSSCredentialsFromDotEnv(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	for _, key := range []string{"ALIBABA_CLOUD_ACCESS_KEY_ID", "ALIBABA_CLOUD_ACCESS_KEY_SECRET", "OSS_ACCESS_KEY_ID", "OSS_ACCESS_KEY_SECRET"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile("go.mod", []byte("module example.test/file"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(".env", []byte("ALIBABA_CLOUD_ACCESS_KEY_ID=local-test\nALIBABA_CLOUD_ACCESS_KEY_SECRET=local-secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := env.LoadEnv(); err != nil {
		t.Fatal(err)
	}
	bindOSSCredentials()
	c, err := credentials.NewEnvironmentVariableCredentialsProvider().GetCredentials(context.Background())
	if err != nil || c.AccessKeyID != "local-test" || c.AccessKeySecret != "local-secret" {
		t.Fatal("OSS did not receive the loaded credential pair")
	}
}
