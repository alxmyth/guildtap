package browser

import (
	"net/url"
	"strings"
)

// RedactURL returns a Sink URL fit for a log or evidence file: the userinfo,
// query and fragment are dropped, since Discord's verify, password-reset and
// OAuth flows put tokens there. The scheme is kept, so about:blank and
// Chrome's error pages stay recognisable. A URL that does not parse is cut
// the same way as written, so the evidence keeps its scheme, host and path.
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return redactRaw(raw)
	}
	u.User, u.RawQuery, u.ForceQuery, u.Fragment, u.RawFragment = nil, "", false, "", ""
	return u.String()
}

// redactRaw drops the query, fragment and userinfo of a URL url.Parse
// rejects: everything from the first ? or #, and in the authority after
// "://", everything up to its last @.
func redactRaw(raw string) string {
	if i := strings.IndexAny(raw, "?#"); i >= 0 {
		raw = raw[:i]
	}
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return raw
	}
	authority, path := rest, ""
	if i := strings.IndexAny(rest, "/\\"); i >= 0 {
		authority, path = rest[:i], rest[i:]
	}
	if i := strings.LastIndex(authority, "@"); i >= 0 {
		authority = authority[i+1:]
	}
	return scheme + "://" + authority + path
}

// IsHCaptchaHost reports whether host is hcaptcha.com or one of its
// subdomains. Pass the request's parsed hostname, never the raw URL, which
// can name hcaptcha.com in its query or userinfo.
func IsHCaptchaHost(host string) bool {
	return host == "hcaptcha.com" || strings.HasSuffix(host, ".hcaptcha.com")
}
