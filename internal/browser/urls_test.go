package browser

import "testing"

func TestRedactURL(t *testing.T) {
	for _, tt := range []struct{ raw, want string }{
		{"https://LEAK-USER:LEAK-PASS@discord.com/login?token=LEAK-QUERY#LEAK-FRAGMENT", "https://discord.com/login"},
		{"https://discord.com/verify#token=LEAK-FRAGMENT?x=LEAK", "https://discord.com/verify"},
		{"https://discord.com/channels/111/222?", "https://discord.com/channels/111/222"},
		{"about:blank", "about:blank"},
		{"chrome-error://chromewebdata/", "chrome-error://chromewebdata/"},
		{"https://discord.com/channels/@me/222", "https://discord.com/channels/@me/222"},
		{"https://discord.com/a%2Fb", "https://discord.com/a%2Fb"},
		// The path may embed another URL's userinfo.
		{"https://example.com/https://LEAK-USER:LEAK-PASS@discord.com/x", "https://example.com"},
		{"https://discord.com/channels/@me/https://LEAK-USER:LEAK-PASS@discord.com/x", "https://discord.com"},
		{"https://example.com/LEAK-USER%40discord.com/x", "https://example.com"},
		// No scheme and host, so there is no telling what the text holds.
		{"https:LEAK-USER:LEAK-PASS@discord.com/x", "(redacted URL)"},
		{"https:/LEAK-USER:LEAK-PASS@discord.com/x", "(redacted URL)"},
		{"https:///LEAK-USER:LEAK-PASS@discord.com/x", "(redacted URL)"},
		{"blob:https://LEAK-USER:LEAK-PASS@discord.com/x", "(redacted URL)"},
		{"data:text/html,LEAK-TOKEN", "(redacted URL)"},
		{"about:LEAK-TOKEN", "(redacted URL)"},
		{"about:blank?LEAK-QUERY", "(redacted URL)"},
		{"//LEAK-USER:LEAK-PASS@discord.com/x", "(redacted URL)"},
		{"LEAK-USER:LEAK-PASS@discord.com/x", "(redacted URL)"},
		{"/LEAK-USER:LEAK-PASS@discord.com/x", "(redacted URL)"},
		{"", "(redacted URL)"},
		// Unparsable.
		{"https://discord.com/%zz?token=LEAK-QUERY", "(redacted URL)"},
		{"https://LEAK-USER:LEAK-PASS@discord.com/%zz#LEAK-FRAGMENT", "(redacted URL)"},
		{"https:LEAK-USER:LEAK-PASS@discord.com/%zz", "(redacted URL)"},
		{"https:LEAK-USER:LEAK-PASS@discord.com/%zz/x://y", "(redacted URL)"},
		{"https:\\\\LEAK-USER:LEAK-PASS@discord.com/%zz", "(redacted URL)"},
		{"//LEAK-USER:LEAK-PASS@discord.com/%zz", "(redacted URL)"},
		{"LEAK-USER:LEAK-PASS@discord.com/%zz", "(redacted URL)"},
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
