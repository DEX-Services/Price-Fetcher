package main

import "testing"

func TestTrustedBI2XStartupOffAndPartialFailClosed(t *testing.T) {
	legacy := "redis://127.0.0.1:6379/0"
	if a, b, e := trustedBI2XConfig("", "", "", "", legacy); a != nil || b != nil || e != nil {
		t.Fatal("unconfigured protected feed activated")
	}
	for _, cfg := range [][4]string{{"https://bitdx-feed.onrender.com/tick", "", "", ""}, {"", "rediss://default:bad@127.0.0.1:6379/0", "", ""}, {"https://bitdx-feed.onrender.com/tick", "rediss://default:bad@127.0.0.1:6379/0", "/not-configured", ""}} {
		if a, b, e := trustedBI2XConfig(cfg[0], cfg[1], cfg[2], cfg[3], legacy); a != nil || b != nil || e == nil {
			t.Fatal("partial protected settings should leave the lane closed")
		}
	}
}
