// Package config loads and validates guildtap.yaml.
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
	"time"

	"github.com/alxmyth/guildtap/internal/snowflake"
	"github.com/alxmyth/guildtap/internal/statepaths"
	"gopkg.in/yaml.v3"
)

// MaxGuilds caps watched guilds (one gateway session each).
const MaxGuilds = 4

// DefaultDebugPort is the capture Chrome's remote debugging port unless
// browser.debugPort says otherwise.
const DefaultDebugPort = 9223

// SubscriberQueueSize is the hub's per-subscriber queue. The replay buffer must
// be smaller; the hub also leaves part of the queue free for live events, so it
// replays slightly fewer than the largest buffer allowed here.
const SubscriberQueueSize = 256

// Config is the parsed guildtap.yaml. Load fills in the defaults.
type Config struct {
	API     API     `yaml:"api"`
	Browser Browser `yaml:"browser"`
	Watch   []Watch `yaml:"watch"`
	Rules   []Rule  `yaml:"rules"`
	Log     Log     `yaml:"log"`
}

// API configures the subscription server.
type API struct {
	Listen           string        `yaml:"listen"`
	ReplayBufferSize int           `yaml:"replayBufferSize"`
	ReplayMaxAge     time.Duration `yaml:"replayMaxAge"`
}

// Browser configures the capture Chrome.
type Browser struct {
	ChromePath string `yaml:"chromePath"`
	ProfileDir string `yaml:"profileDir"`
	DebugPort  int    `yaml:"debugPort"`
}

// Watch lists the channels to capture in one guild.
type Watch struct {
	GuildID    string   `yaml:"guildId"`
	ChannelIDs []string `yaml:"channelIds"`
}

// Rule tags messages that satisfy every criterion it sets.
type Rule struct {
	Name       string   `yaml:"name"`
	ChannelIDs []string `yaml:"channelIds"`
	AuthorIDs  []string `yaml:"authorIds"`
	RoleIDs    []string `yaml:"roleIds"`
	Pattern    string   `yaml:"pattern"`
}

// Log configures the event log.
type Log struct {
	EventsFile string `yaml:"eventsFile"`
}

var ruleName = regexp.MustCompile(`^[a-z0-9-]+$`)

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
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
		return nil, errors.New("config: expected a single YAML document")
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
	dataDir := statepaths.DataDir(home)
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
		c.Browser.ProfileDir = statepaths.CaptureProfile(home)
	}
	c.Browser.ProfileDir = statepaths.ExpandHome(c.Browser.ProfileDir, home)
	if c.Browser.DebugPort == 0 {
		c.Browser.DebugPort = DefaultDebugPort
	}
	if c.Log.EventsFile == "" {
		c.Log.EventsFile = filepath.Join(dataDir, "events.jsonl")
	}
	c.Log.EventsFile = statepaths.ExpandHome(c.Log.EventsFile, home)
}

func (c *Config) validate() error {
	if len(c.Watch) == 0 {
		return errors.New("watch: at least one guild is required")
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
		if err := checkID(w.GuildID); err != nil {
			return fmt.Errorf("watch[%d].guildId: %w", i, err)
		}
		if guilds[w.GuildID] {
			return fmt.Errorf("watch[%d].guildId: duplicate guild %s", i, w.GuildID)
		}
		guilds[w.GuildID] = true
		if len(w.ChannelIDs) == 0 {
			return fmt.Errorf("watch[%d].channelIds: at least one channel is required", i)
		}
		for _, ch := range w.ChannelIDs {
			if err := checkID(ch); err != nil {
				return fmt.Errorf("watch[%d].channelIds: %w", i, err)
			}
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
		for _, id := range r.AuthorIDs {
			if err := checkID(id); err != nil {
				return fmt.Errorf("rules[%d].authorIds: %w", i, err)
			}
		}
		for _, id := range r.RoleIDs {
			if err := checkID(id); err != nil {
				return fmt.Errorf("rules[%d].roleIds: %w", i, err)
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
	return nil
}

// checkID rejects a value that cannot be a Discord ID, such as a name or a
// pasted URL. It would never match, and guild and channel IDs become part of
// the URL Chrome opens.
func checkID(id string) error {
	if _, err := snowflake.Time(id); err != nil {
		return fmt.Errorf("%q is not a Discord ID (digits only)", id)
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
