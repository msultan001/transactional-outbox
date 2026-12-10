package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadConfigFromOSEnv(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("POSTGRES_USER", "alice")
	t.Setenv("POSTGRES_PASSWORD", "secret")
	t.Setenv("POSTGRES_DB", "ordersdb")
	t.Setenv("DB_URL", "postgres://alice:secret@localhost:5432/ordersdb?sslmode=disable")
	t.Setenv("REDIS_URL", "redis:6379")
	t.Setenv("HTTP_ADDR", ":9090")

	cfg := LoadConfig()

	if cfg.POSTGRESUSER != "alice" || cfg.POSTGRESPASSWORD != "secret" || cfg.POSTGRESDB != "ordersdb" {
		t.Fatalf("unexpected postgres fields: %+v", cfg)
	}
	wantDB := "postgres://alice:secret@localhost:5432/ordersdb?sslmode=disable"
	if cfg.DB_URL != wantDB {
		t.Fatalf("expected DB_URL %q, got %q", wantDB, cfg.DB_URL)
	}
	if cfg.REDISUrl != "redis:6379" {
		t.Fatalf("expected REDISUrl %q, got %q", "redis:6379", cfg.REDISUrl)
	}
	if cfg.HTTPAddr != ":9090" {
		t.Fatalf("expected HTTPAddr %q, got %q", ":9090", cfg.HTTPAddr)
	}
}

func TestLoadConfigReadsDotEnvFromParentDir(t *testing.T) {
	root := t.TempDir()
	subDir := filepath.Join(root, "services", "order", "cmd")
	if err := os.MkdirAll(subDir, 0755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(subDir)

	t.Setenv("POSTGRES_USER", "")
	t.Setenv("POSTGRES_PASSWORD", "")
	t.Setenv("POSTGRES_DB", "")
	t.Setenv("DB_URL", "")
	t.Setenv("REDIS_URL", "")
	t.Setenv("HTTP_ADDR", ":7777") // OS env should override .env

	envContent := "# comment\nDB_URL=\"postgres://envuser:envpass@localhost:5432/envdb?sslmode=disable\"\nREDIS_URL=127.0.0.1:6380\nHTTP_ADDR=:8888\n"
	if err := os.WriteFile(filepath.Join(root, ".env"), []byte(envContent), 0600); err != nil {
		t.Fatal(err)
	}

	cfg := LoadConfig()

	wantDB := "postgres://envuser:envpass@localhost:5432/envdb?sslmode=disable"
	if cfg.DB_URL != wantDB {
		t.Fatalf("expected DB_URL %q, got %q", wantDB, cfg.DB_URL)
	}
	if cfg.REDISUrl != "127.0.0.1:6380" {
		t.Fatalf("expected REDISUrl %q, got %q", "127.0.0.1:6380", cfg.REDISUrl)
	}
	if cfg.HTTPAddr != ":7777" {
		t.Fatalf("expected OS env HTTPAddr %q to take precedence, got %q", ":7777", cfg.HTTPAddr)
	}
}
