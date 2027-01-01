package config

import (
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestProviderSpeedTestTimeWithSpace(t *testing.T) {
	want := time.Date(2026, 1, 2, 18, 55, 20, 636915000, time.UTC)
	for _, value := range []string{
		"2026-01-02 19:55:20.636915+01:00",
		"2026-01-02T19:55:20.636915+01:00",
		"'2026-01-02T19:55:20.636915+01:00'",
	} {
		var cfg Config
		if err := yaml.Unmarshal([]byte("providers:\n  - host: news.example\n    last_speed_test_time: "+value+"\n"), &cfg); err != nil {
			t.Fatalf("%s: %v", value, err)
		}
		p := cfg.Providers[0]
		if p.Host != "news.example" || p.LastSpeedTestTime == nil || !p.LastSpeedTestTime.Equal(want) {
			t.Errorf("%s: got host %q, time %v", value, p.Host, p.LastSpeedTestTime)
		}
	}
}
