package browser

import "testing"

func TestRedactURL(t *testing.T) {
	for _, tt := range []struct{ raw, want string }{
		{"https://LEAK-USER:LEAK-PASS@discord.com/login?token=LEAK-QUERY#LEAK-FRAGMENT", "https://discord.com/login"},
		{"https://discord.com/verify#token=LEAK-FRAGMENT?x=LEAK", "https://discord.com/verify"},
		{"https://discord.com/channels/111/222?", "https://discord.com/channels/111/222"},
		{"about:blank", "about:blank"},
		{"chrome-error://chromewebdata/", "chrome-error://chromewebdata/"},
		// These do not parse, so they are cut as written.
		{"https://discord.com/%zz?token=LEAK-QUERY", "https://discord.com/%zz"},
		{"https://LEAK-USER:LEAK-PASS@discord.com/%zz#LEAK-FRAGMENT", "https://discord.com/%zz"},
		{"https://LEAK-USER@discord.com/a@b/%zz", "https://discord.com/a@b/%zz"},
		{"https://LEAK-USER@discord.com\\%zz", "https://discord.com\\%zz"},
	} {
		if got := RedactURL(tt.raw); got != tt.want {
			t.Errorf("RedactURL(%q) = %q, want %q", tt.raw, got, tt.want)
		}
	}
}

func TestIsHCaptchaHost(t *testing.T) {
	for _, tt := range []struct {
		host string
		want bool
	}{
		{"hcaptcha.com", true},
		{"api.hcaptcha.com", true},
		{"newassets.hcaptcha.com", true},
		{"discord.com", false},
		{"hcaptcha.com.example.net", false},
		{"nothcaptcha.com", false},
		{"", false},
	} {
		if got := IsHCaptchaHost(tt.host); got != tt.want {
			t.Errorf("IsHCaptchaHost(%q) = %v, want %v", tt.host, got, tt.want)
		}
	}
}
