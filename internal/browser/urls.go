package browser

import (
	"net/url"
	"strings"
)

// redactedURL stands in for a URL RedactURL cannot show safely.
const redactedURL = "(redacted URL)"

// RedactURL returns a Sink URL fit for a log or evidence file: only the
// scheme, host and path are kept, since Discord's verify, password-reset and
// OAuth flows put tokens in the query and fragment, and userinfo is a
// credential. It fails closed. A URL without both a scheme and a host is
// replaced whole, as is one that does not parse, because there is no telling
// where a credential in it would be; about:blank, which every window opens
// at, is the exception. A path with an @ may embed another URL's userinfo
// and is dropped. The @ of /channels/@me, Discord's own page for a signed-in
// user outside any server, is literal and not a credential, and seeing that
// page in a log shows that a window is not on its watched channel.
func RedactURL(raw string) string {
	if raw == "about:blank" {
		return raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return redactedURL
	}
	kept := url.URL{Scheme: u.Scheme, Host: u.Host}
	if !strings.Contains(strings.TrimPrefix(u.Path, "/channels/@me"), "@") {
		kept.Path, kept.RawPath = u.Path, u.RawPath
	}
	return kept.String()
}

// IsHCaptchaHost reports whether host is hcaptcha.com or one of its
// subdomains. Pass the request's parsed hostname, never the raw URL, which
// can name hcaptcha.com in its query or userinfo.
func IsHCaptchaHost(host string) bool {
	return host == "hcaptcha.com" || strings.HasSuffix(host, ".hcaptcha.com")
}
