// Package config loads and validates discord-watch.yaml.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// MaxGuilds caps watched guilds (one gateway session each).
const MaxGuilds = 4

// SubscriberQueueSize is the hub's per-subscriber queue; the replay buffer
// must be smaller so a replay can never overflow a fresh subscriber.
const SubscriberQueueSize = 256

type Config struct {
	API     API     `yaml:"api"`
	Browser Browser `yaml:"browser"`
	Watch   []Watch `yaml:"watch"`
	Rules   []Rule  `yaml:"rules"`
	Alerts  Alerts  `yaml:"alerts"`
	Log     Log     `yaml:"log"`
}

type API struct {
	Listen           string        `yaml:"listen"`
	ReplayBufferSize int           `yaml:"replayBufferSize"`
	ReplayMaxAge     time.Duration `yaml:"replayMaxAge"`
}

type Browser struct {
	ChromePath string `yaml:"chromePath"`
	ProfileDir string `yaml:"profileDir"`
	DebugPort  int    `yaml:"debugPort"`
}

type Watch struct {
	GuildID    string   `yaml:"guildId"`
	ChannelIDs []string `yaml:"channelIds"`
}

type Rule struct {
	Name       string   `yaml:"name"`
	ChannelIDs []string `yaml:"channelIds"`
	AuthorIDs  []string `yaml:"authorIds"`
	RoleIDs    []string `yaml:"roleIds"`
	Pattern    string   `yaml:"pattern"`
}

type Alerts struct {
	NtfyURL        string        `yaml:"ntfyUrl"`
	RepeatInterval time.Duration `yaml:"repeatInterval"`
}

type Log struct {
	EventsFile string `yaml:"eventsFile"`
}

var ruleName = regexp.MustCompile(`^[a-z0-9-]+$`)

func expandHome(p, home string) string {
	if p == "~" {
		return home
	}
	if strings.HasPrefix(p, "~/") {
		return filepath.Join(home, p[2:])
	}
	return p
}

// Load reads, defaults and validates a config file.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := &Config{}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("config: empty file %s", path)
		}
		return nil, fmt.Errorf("config: %w", err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("config: resolving home directory: %w", err)
	}
	cfg.applyDefaults(home)
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return cfg, nil
}

func (c *Config) applyDefaults(home string) {
	dataDir := filepath.Join(home, ".local", "share", "discord-watch")
	if c.API.Listen == "" {
		c.API.Listen = "127.0.0.1:7777"
	}
	if c.API.ReplayBufferSize == 0 {
		c.API.ReplayBufferSize = 200
	}
	if c.API.ReplayMaxAge == 0 {
		c.API.ReplayMaxAge = 60 * time.Second
	}
	if c.Browser.ProfileDir == "" {
		c.Browser.ProfileDir = filepath.Join(dataDir, "chrome-profile")
	}
	c.Browser.ProfileDir = expandHome(c.Browser.ProfileDir, home)
	if c.Browser.DebugPort == 0 {
		c.Browser.DebugPort = 9223
	}
	if c.Alerts.RepeatInterval == 0 {
		c.Alerts.RepeatInterval = 15 * time.Minute
	}
	if c.Log.EventsFile == "" {
		c.Log.EventsFile = filepath.Join(dataDir, "events.jsonl")
	}
	c.Log.EventsFile = expandHome(c.Log.EventsFile, home)
}

func (c *Config) validate() error {
	if len(c.Watch) == 0 {
		return fmt.Errorf("watch: at least one guild is required")
	}
	if len(c.Watch) > MaxGuilds {
		return fmt.Errorf("watch: at most %d guilds are supported, got %d", MaxGuilds, len(c.Watch))
	}
	channels := map[string]int{}
	guilds := map[string]bool{}
	for i, w := range c.Watch {
		if w.GuildID == "" {
			return fmt.Errorf("watch[%d].guildId: required", i)
		}
		if guilds[w.GuildID] {
			return fmt.Errorf("watch[%d].guildId: duplicate guild %s", i, w.GuildID)
		}
		guilds[w.GuildID] = true
		if len(w.ChannelIDs) == 0 {
			return fmt.Errorf("watch[%d].channelIds: at least one channel is required", i)
		}
		for _, ch := range w.ChannelIDs {
			if prev, dup := channels[ch]; dup {
				return fmt.Errorf("watch[%d].channelIds: channel %s already listed under watch[%d]", i, ch, prev)
			}
			channels[ch] = i
		}
	}

	names := map[string]bool{}
	for i, r := range c.Rules {
		if !ruleName.MatchString(r.Name) {
			return fmt.Errorf("rules[%d].name: %q must match ^[a-z0-9-]+$", i, r.Name)
		}
		if names[r.Name] {
			return fmt.Errorf("rules[%d].name: duplicate rule %q", i, r.Name)
		}
		names[r.Name] = true
		if r.Pattern == "" && len(r.ChannelIDs) == 0 && len(r.AuthorIDs) == 0 && len(r.RoleIDs) == 0 {
			return fmt.Errorf("rules[%d]: rule %q has no criteria", i, r.Name)
		}
		for _, ch := range r.ChannelIDs {
			if _, ok := channels[ch]; !ok {
				return fmt.Errorf("rules[%d].channelIds: channel %s is not in watch (dead rule)", i, ch)
			}
		}
		if r.Pattern != "" {
			if _, err := regexp.Compile(r.Pattern); err != nil {
				return fmt.Errorf("rules[%d].pattern: %w", i, err)
			}
		}
	}

	host, portStr, err := net.SplitHostPort(c.API.Listen)
	if err != nil {
		return fmt.Errorf("api.listen: %w", err)
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("api.listen: %q must be a loopback address", c.API.Listen)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("api.listen: port %q must be a number in 1-65535", portStr)
	}
	if c.Browser.DebugPort < 1 || c.Browser.DebugPort > 65535 {
		return fmt.Errorf("browser.debugPort: %d must be in 1-65535", c.Browser.DebugPort)
	}
	if port == c.Browser.DebugPort {
		return fmt.Errorf("browser.debugPort: %d is the same as the api.listen port", port)
	}
	if c.API.ReplayBufferSize <= 0 || c.API.ReplayBufferSize >= SubscriberQueueSize {
		return fmt.Errorf("api.replayBufferSize: %d must be in 1-%d", c.API.ReplayBufferSize, SubscriberQueueSize-1)
	}
	if c.API.ReplayMaxAge <= 0 {
		return fmt.Errorf("api.replayMaxAge: %s must be positive", c.API.ReplayMaxAge)
	}
	if c.Alerts.RepeatInterval <= 0 {
		return fmt.Errorf("alerts.repeatInterval: %s must be positive", c.Alerts.RepeatInterval)
	}
	return nil
}

// Watched reports whether a channel is in any watch entry.
func (c *Config) Watched(channelID string) bool { return c.GuildOf(channelID) != "" }

// GuildOf returns the watched guild a channel belongs to, or "".
func (c *Config) GuildOf(channelID string) string {
	for _, w := range c.Watch {
		for _, ch := range w.ChannelIDs {
			if ch == channelID {
				return w.GuildID
			}
		}
	}
	return ""
}
