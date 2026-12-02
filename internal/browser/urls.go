package browser

import (
	"net/url"
	"strings"
)

// RedactURL returns a Sink URL fit for a log or evidence file: the userinfo,
// query and fragment are dropped, since Discord's verify, password-reset and
// OAuth flows put tokens there. The scheme is kept, so about:blank and
// Chrome's error pages stay recognisable. A URL that does not parse yields "".
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	u.User, u.RawQuery, u.ForceQuery, u.Fragment, u.RawFragment = nil, "", false, "", ""
	return u.String()
}

// IsHCaptchaHost reports whether host is hcaptcha.com or one of its
// subdomains. Pass the request's parsed hostname, never the raw URL, which
// can name hcaptcha.com in its query or userinfo.
func IsHCaptchaHost(host string) bool {
	return host == "hcaptcha.com" || strings.HasSuffix(host, ".hcaptcha.com")
}
