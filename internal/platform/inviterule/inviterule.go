// Package inviterule is Synapse's invite rules (storage/invite_rule.py) and
// get_invite_config_for_user (storage/databases/main/account_data.py,
// v1.166.0): what a user's invite permission config says about an inviter.
//
// Three callers in Synapse, all mirrored here: the push evaluator (an invite
// that is not ALLOW gets no push actions), sync (legacy and sliding drop an
// invite whose inviter is IGNORE) and federation /invite (BLOCK refuses it;
// main's).
package inviterule

import (
	"unicode/utf8"

	"github.com/tidwall/gjson"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/acl"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/pdu"
)

// The account data types (api/constants.py).
const (
	MSC4380Type = "m.invite_permission_config"
	MSC4155Type = "org.matrix.msc4155.invite_permission_config"
)

// Rule is InviteRule.
type Rule int

const (
	Allow Rule = iota
	Ignore
	Block
)

func (r Rule) String() string { return [...]string{"allow", "ignore", "block"}[r] }

// Config is one user's InviteRulesConfig, as get_invite_config_for_user
// picks it from the two account data entries.
type Config struct {
	err error // raised by get_invite_config_for_user

	// msc4380 is a non-empty m.invite_permission_config: its default rule
	// applies to everyone.
	msc4380     bool
	defaultRule Rule

	// msc4155 is an MSC4155 config (read only while msc4155_enabled).
	msc4155 bool
	// users and servers are the patterns per rule, in Allow, Ignore, Block
	// order.
	users, servers [3][]string
}

// Load is get_invite_config_for_user, given the content of each type and
// whether the user has it (account data's `content`, as stored).
//
// An MSC4380 config applies when it is truthy (#20476, v1.166.0: an empty
// one, which is what an MSC3391 delete leaves, says nothing); an MSC4155 one
// whenever present and msc4155Enabled.
func Load(msc4380 []byte, has4380 bool, msc4155 []byte, has4155 bool, msc4155Enabled bool) *Config {
	if has4380 {
		j := gjson.ParseBytes(msc4380)
		if pyTruthy(j) {
			if !j.IsObject() {
				// data.get on anything but a dict raises.
				return &Config{err: &pdu.RaiseError{Msg: "invite permission config is not an object"}}
			}
			d := pdu.Get(j, "default_action")
			c := &Config{msc4380: true}
			if d.Type == gjson.String && d.Str == "block" {
				c.defaultRule = Block
			}
			return c
		}
	}
	if !msc4155Enabled || !has4155 {
		return &Config{}
	}
	c := &Config{msc4155: true}
	j := gjson.ParseBytes(msc4155)
	if !pyTruthy(j) {
		// `if account_data:`: no rules.
		return c
	}
	if !j.IsObject() {
		return &Config{err: &pdu.RaiseError{Msg: "msc4155 invite config is not an object"}}
	}
	field := func(name string) []string {
		v := pdu.Get(j, name)
		if !v.IsArray() {
			return nil
		}
		var out []string
		for _, x := range v.Array() {
			// len() of a str is code points; longer than 255 is skipped.
			if x.Type == gjson.String && x.Str != "" && utf8.RuneCountInString(x.Str) <= 255 {
				out = append(out, x.Str)
			}
		}
		return out
	}
	c.users = [3][]string{field("allowed_users"), field("ignored_users"), field("blocked_users")}
	c.servers = [3][]string{field("allowed_servers"), field("ignored_servers"), field("blocked_servers")}
	return c
}

// Rule is get_invite_rule(inviter). The error is what Synapse raises: a
// malformed config, or (for an MSC4155 config) an inviter that is not a
// user ID.
func (c *Config) Rule(inviter string) (Rule, error) {
	switch {
	case c.err != nil:
		return Allow, c.err
	case c.msc4380:
		return c.defaultRule, nil
	case !c.msc4155:
		return Allow, nil
	}
	// UserID.from_string first, whatever the rules.
	domain, ok := domainOf(inviter)
	if !ok {
		return Allow, &pdu.RaiseError{Msg: "invalid user id " + inviter}
	}
	// User rules before server rules, each in Allow, Ignore, Block order.
	for i, patterns := range c.users {
		for _, p := range patterns {
			if acl.GlobMatch(p, inviter) {
				return Rule(i), nil
			}
		}
	}
	for i, patterns := range c.servers {
		for _, p := range patterns {
			if acl.GlobMatch(p, domain) {
				return Rule(i), nil
			}
		}
	}
	return Allow, nil
}

// domainOf is UserID.from_string's domain: an '@' sigil and a ':'.
func domainOf(s string) (string, bool) {
	if len(s) < 1 || s[0] != '@' {
		return "", false
	}
	for i := 1; i < len(s); i++ {
		if s[i] == ':' {
			return s[i+1:], true
		}
	}
	return "", false
}

// pyTruthy is Python's bool() of a decoded JSON value.
func pyTruthy(v gjson.Result) bool {
	switch v.Type {
	case gjson.False, gjson.Null:
		return false
	case gjson.True:
		return true
	case gjson.Number:
		return v.Num != 0
	case gjson.String:
		return v.Str != ""
	}
	if v.IsArray() {
		return len(v.Array()) > 0
	}
	if v.IsObject() {
		return len(v.Map()) > 0
	}
	return false
}

// Fetch is Load reading only what Synapse reads: the MSC4155 entry only
// when the MSC4380 one does not apply and msc4155Enabled.
func Fetch(get func(typ string) ([]byte, bool, error), msc4155Enabled bool) (*Config, error) {
	data, ok, err := get(MSC4380Type)
	if err != nil {
		return nil, err
	}
	if ok && pyTruthy(gjson.ParseBytes(data)) || !msc4155Enabled {
		return Load(data, ok, nil, false, msc4155Enabled), nil
	}
	data4155, ok4155, err := get(MSC4155Type)
	if err != nil {
		return nil, err
	}
	return Load(data, ok, data4155, ok4155, msc4155Enabled), nil
}

// Lazy reads a Config the first time a rule is asked for, for callers that
// need one only when there is an invite to judge.
type Lazy struct {
	Load func() (*Config, error)
	c    *Config
}

// Ignores reports whether inviter's rule is Ignore, as sync asks.
func (l *Lazy) Ignores(inviter string) (bool, error) {
	if l.c == nil {
		c, err := l.Load()
		if err != nil {
			return false, err
		}
		l.c = c
	}
	r, err := l.c.Rule(inviter)
	return r == Ignore, err
}
