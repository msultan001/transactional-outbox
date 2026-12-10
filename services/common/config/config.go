package config

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
)

type Config struct {
	POSTGRESUSER     string
	POSTGRESPASSWORD string
	POSTGRESDB       string
	REDISUrl         string
	DB_URL           string
	HTTPAddr         string
}

func NewConfig(add string) *Config {
	return &Config{
		POSTGRESUSER: add,
	}
}

// Load populates Config from the nearest .env file (walking up parent directories) and OS environment variables.
func (c *Config) Load() {
	if envPath, ok := findEnvFile(".env"); ok {
		_ = loadEnvFile(envPath)
	}

	c.POSTGRESUSER = os.Getenv("POSTGRES_USER")
	c.POSTGRESPASSWORD = os.Getenv("POSTGRES_PASSWORD")
	c.POSTGRESDB = os.Getenv("POSTGRES_DB")
	c.REDISUrl = os.Getenv("REDIS_URL")
	c.DB_URL = os.Getenv("DB_URL")
	c.HTTPAddr = os.Getenv("HTTP_ADDR")
}

// findEnvFile searches for filename starting from the current working directory and walking up to root.
func findEnvFile(filename string) (string, bool) {
	dir, err := os.Getwd()
	if err != nil {
		return "", false
	}
	for {
		candidate := filepath.Join(dir, filename)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

// loadEnvFile reads KEY=VALUE pairs from path and sets any unset environment variables.
func loadEnvFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}
		if key == "" {
			continue
		}
		if existing, exists := os.LookupEnv(key); !exists || existing == "" {
			_ = os.Setenv(key, val)
		}
	}
	return scanner.Err()
}

// LoadConfig creates and loads a Config from .env and environment variables.
func LoadConfig() *Config {
	cfg := &Config{}
	cfg.Load()
	return cfg
}
