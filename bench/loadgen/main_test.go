package main

import (
	"math"
	"testing"
)

func validConfig() Config {
	return Config{Mode: "http", Port: 8000, Conns: 64, DurationS: 10, WarmupS: 2, TimeoutS: 5,
		Pipeline: 1, Size: 1024, Window: 1}
}

func TestValidateRefusesSettingsThatCannotMeasureAnything(t *testing.T) {
	if err := validate(ptr(validConfig())); err != nil {
		t.Fatalf("the defaults were refused: %v", err)
	}
	bad := map[string]func(*Config){
		"-d 0":        func(c *Config) { c.DurationS = 0 },
		"-d NaN":      func(c *Config) { c.DurationS = math.NaN() },
		"-c 0":        func(c *Config) { c.Conns = 0 },
		"-c -1":       func(c *Config) { c.Conns = -1 },
		"-timeout 0":  func(c *Config) { c.TimeoutS = 0 },
		"-warmup -1":  func(c *Config) { c.WarmupS = -1 },
		"-rate +Inf":  func(c *Config) { c.Rate = math.Inf(1) },
		"-pipeline 0": func(c *Config) { c.Pipeline = 0 },
		"-window 0":   func(c *Config) { c.Window = 0 },
		"-size 0":     func(c *Config) { c.Size = 0 },
		"-body -1":    func(c *Config) { c.Body = -1 },
		"-port 0":     func(c *Config) { c.Port = 0 },
		"-mode nope":  func(c *Config) { c.Mode = "nope" },
	}
	for name, spoil := range bad {
		c := validConfig()
		spoil(&c)
		if validate(&c) == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	// Phases replace -d: a zero -d is fine with them.
	c := validConfig()
	c.Phases, c.DurationS = "100:1s", 0
	if err := validate(&c); err != nil {
		t.Errorf("phases with -d 0 were refused: %v", err)
	}
}

func TestPhasesMustHaveAPositiveDurationAndAUsableRate(t *testing.T) {
	for _, spec := range []string{"100:0s", "100:-1s", "-5:1s", "NaN:1s"} {
		if _, _, err := parsePhases(spec); err == nil {
			t.Errorf("%q was accepted", spec)
		}
	}
	if _, total, err := parsePhases("50:1s,150:2s"); err != nil || total.Seconds() != 3 {
		t.Errorf("a valid schedule: total %v, err %v", total, err)
	}
}

func ptr(c Config) *Config { return &c }
