package analyst

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadDotEnv(t *testing.T) {
	if err := LoadDotEnv(filepath.Join(t.TempDir(), "does-not-exist.env")); err != nil {
		t.Fatalf("missing .env should return nil, got %v", err)
	}

	envPath := filepath.Join(t.TempDir(), ".env")
	content := `
# comment line
LLM_API_URL="https://openrouter.ai/api/v1"
export LLM_MODEL='openai/gpt-4.1-nano'
PLAIN_VAL = unquoted-value
EMPTY_VAL=""
PRESERVED_KEY="from-file"
`
	if err := os.WriteFile(envPath, []byte(content), 0600); err != nil {
		t.Fatalf("write env: %v", err)
	}

	t.Setenv("LLM_API_URL", "")
	t.Setenv("LLM_MODEL", "")
	t.Setenv("PLAIN_VAL", "")
	t.Setenv("PRESERVED_KEY", "from-process")

	if err := LoadDotEnv(envPath); err != nil {
		t.Fatalf("LoadDotEnv failed: %v", err)
	}

	if got := os.Getenv("LLM_API_URL"); got != "https://openrouter.ai/api/v1" {
		t.Fatalf("LLM_API_URL = %q", got)
	}
	if got := os.Getenv("LLM_MODEL"); got != "openai/gpt-4.1-nano" {
		t.Fatalf("LLM_MODEL = %q", got)
	}
	if got := os.Getenv("PLAIN_VAL"); got != "unquoted-value" {
		t.Fatalf("PLAIN_VAL = %q", got)
	}
	if got := os.Getenv("PRESERVED_KEY"); got != "from-process" {
		t.Fatalf("expected process env var preserved, got %q", got)
	}
}
