package gptrouter

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
)

var ErrUnavailable = errors.New("GPT router requires model_hub and ferry providers")

type Upstream struct {
	Provider string
	Model    string
	BaseURL  string      `json:"-"`
	Headers  http.Header `json:"-"`
}

type Config struct {
	MaxInFlight      int
	FirstByteTimeout time.Duration
	Cooldown         time.Duration
	StickyCooldown   time.Duration
	RampCleanCount   int
	Primary          Upstream                                                                         `json:"-"`
	Fallback         Upstream                                                                         `json:"-"`
	Now              func() time.Time                                                                 `json:"-"`
	OnMetric         func(turnID, provider, modelName string, ok bool, tags MetricTags, at time.Time) `json:"-"`
}

func (config Config) normalized() (Config, error) {
	if config.MaxInFlight == 0 {
		config.MaxInFlight = 5
	}
	if config.FirstByteTimeout == 0 {
		config.FirstByteTimeout = 25 * time.Second
	}
	if config.Cooldown == 0 {
		config.Cooldown = 120 * time.Second
	}
	if config.StickyCooldown == 0 {
		config.StickyCooldown = 3 * time.Minute
	}
	if config.RampCleanCount == 0 {
		config.RampCleanCount = 3
	}
	if config.MaxInFlight < 1 || config.FirstByteTimeout < 0 || config.Cooldown < 0 || config.StickyCooldown < 0 || config.RampCleanCount < 1 {
		return Config{}, errors.New("invalid GPT router limits")
	}
	config.Cooldown = min(config.Cooldown, 15*time.Minute)
	config.StickyCooldown = min(config.StickyCooldown, 12*time.Minute)
	if config.Now == nil {
		config.Now = time.Now
	}
	config.Primary.Provider, config.Fallback.Provider = "model_hub", "ferry"
	if config.Primary.Model == "" {
		config.Primary.Model = "gpt-6-astra"
	}
	if config.Fallback.Model == "" {
		config.Fallback.Model = "ferry-gpt-6-astra-ap"
	}
	for _, upstream := range []*Upstream{&config.Primary, &config.Fallback} {
		address, err := url.Parse(upstream.BaseURL)
		if err != nil || address.Host == "" || (address.Scheme != "http" && address.Scheme != "https") ||
			address.User != nil || address.RawQuery != "" || address.Fragment != "" {
			return Config{}, errors.New("invalid GPT upstream URL")
		}
		upstream.BaseURL = strings.TrimRight(upstream.BaseURL, "/")
		upstream.Headers = upstream.Headers.Clone()
		for name, values := range upstream.Headers {
			if !validHeaderName(name) || hopHeader(name) || strings.EqualFold(name, "Host") {
				return Config{}, errors.New("invalid GPT upstream header")
			}
			for _, value := range values {
				if strings.ContainsAny(value, "\r\n") {
					return Config{}, errors.New("invalid GPT upstream header")
				}
			}
		}
	}
	return config, nil
}

type codexProvider struct {
	BaseURL        string            `toml:"base_url"`
	HTTPHeaders    map[string]string `toml:"http_headers"`
	EnvHTTPHeaders map[string]string `toml:"env_http_headers"`
	EnvKey         string            `toml:"env_key"`
	Auth           struct {
		TokenFile string   `toml:"token_file"`
		File      string   `toml:"file"`
		Env       string   `toml:"env"`
		EnvKey    string   `toml:"env_key"`
		Command   string   `toml:"command"`
		Args      []string `toml:"args"`
	} `toml:"auth"`
}

func LoadFromCodexConfig(codexConfigPath string) (Config, error) {
	data, err := os.ReadFile(codexConfigPath)
	if errors.Is(err, os.ErrNotExist) {
		return Config{}, ErrUnavailable
	}
	if err != nil {
		return Config{}, errors.New("cannot read Codex router configuration")
	}
	var document struct {
		Providers map[string]codexProvider `toml:"model_providers"`
		Router    struct {
			MaxInFlight      int    `toml:"max_inflight"`
			FirstByteTimeout string `toml:"first_byte_timeout"`
			Cooldown         string `toml:"cooldown"`
			StickyCooldown   string `toml:"sticky_cooldown"`
			RampCleanCount   int    `toml:"ramp_clean_count"`
		} `toml:"a2a_gpt_router"`
	}
	if toml.Unmarshal(data, &document) != nil {
		return Config{}, errors.New("invalid Codex router configuration")
	}
	primary, havePrimary := document.Providers["model_hub"]
	fallback, haveFallback := document.Providers["ferry"]
	if !havePrimary || !haveFallback || primary.BaseURL == "" || fallback.BaseURL == "" {
		return Config{}, ErrUnavailable
	}
	config := Config{MaxInFlight: document.Router.MaxInFlight, RampCleanCount: document.Router.RampCleanCount}
	for _, duration := range []struct {
		text   string
		target *time.Duration
	}{
		{document.Router.FirstByteTimeout, &config.FirstByteTimeout},
		{document.Router.Cooldown, &config.Cooldown},
		{document.Router.StickyCooldown, &config.StickyCooldown},
	} {
		if duration.text != "" {
			*duration.target, err = time.ParseDuration(duration.text)
			if err != nil || *duration.target <= 0 {
				return Config{}, errors.New("invalid GPT router duration")
			}
		}
	}
	if config.Primary, err = primary.upstream(filepath.Dir(codexConfigPath)); err != nil {
		return Config{}, err
	}
	if config.Fallback, err = fallback.upstream(filepath.Dir(codexConfigPath)); err != nil {
		return Config{}, err
	}
	return config.normalized()
}

func (provider codexProvider) upstream(directory string) (Upstream, error) {
	upstream := Upstream{BaseURL: provider.BaseURL, Headers: make(http.Header)}
	for name, value := range provider.HTTPHeaders {
		upstream.Headers.Set(name, value)
	}
	for name, env := range provider.EnvHTTPHeaders {
		value := os.Getenv(env)
		if value == "" {
			return Upstream{}, errors.New("missing GPT upstream header environment")
		}
		upstream.Headers.Set(name, value)
	}
	env := provider.EnvKey
	if env == "" {
		env = provider.Auth.EnvKey
	}
	if env == "" {
		env = provider.Auth.Env
	}
	var token string
	switch {
	case env != "":
		token = os.Getenv(env)
		if token == "" {
			return Upstream{}, errors.New("missing GPT upstream credential environment")
		}
	case provider.Auth.TokenFile != "" || provider.Auth.File != "":
		path := provider.Auth.TokenFile
		if path == "" {
			path = provider.Auth.File
		}
		if strings.HasPrefix(path, "~/") {
			home, err := os.UserHomeDir()
			if err != nil {
				return Upstream{}, errors.New("cannot resolve GPT credential home")
			}
			path = filepath.Join(home, path[2:])
		} else if !filepath.IsAbs(path) {
			path = filepath.Join(directory, path)
		}
		file, err := os.Open(path)
		if err != nil {
			return Upstream{}, errors.New("cannot read GPT credential file")
		}
		data, err := io.ReadAll(io.LimitReader(file, 64*1024+1))
		file.Close()
		if err != nil || len(data) > 64*1024 {
			return Upstream{}, errors.New("invalid GPT credential file")
		}
		token = string(data)
	case provider.Auth.Command != "":
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		command := exec.CommandContext(ctx, provider.Auth.Command, provider.Auth.Args...)
		command.WaitDelay = 100 * time.Millisecond
		output := &credentialOutput{}
		command.Stdout = output
		if command.Run() != nil || output.overflow {
			return Upstream{}, errors.New("GPT credential command failed")
		}
		token = string(output.data)
	}
	token = strings.TrimSpace(token)
	if token == "" && (env != "" || provider.Auth.Command != "" || provider.Auth.File != "" || provider.Auth.TokenFile != "") {
		return Upstream{}, errors.New("empty GPT upstream credential")
	}
	if token != "" {
		upstream.Headers.Set("Authorization", "Bearer "+token)
	}
	if upstream.Headers.Get("Authorization") == "" && len(upstream.Headers) == 0 {
		return Upstream{}, errors.New("missing GPT upstream credentials")
	}
	return upstream, nil
}

type credentialOutput struct {
	data     []byte
	overflow bool
}

func (output *credentialOutput) Write(data []byte) (int, error) {
	if len(output.data)+len(data) > 64*1024 {
		output.overflow = true
	} else if !output.overflow {
		output.data = append(output.data, data...)
	}
	return len(data), nil
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for _, char := range name {
		if !((char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') ||
			(char >= '0' && char <= '9') || strings.ContainsRune("!#$%&'*+-.^_`|~", char)) {
			return false
		}
	}
	return true
}
