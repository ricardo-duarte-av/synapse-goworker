package inviterule

import "testing"

func TestRule(t *testing.T) {
	const inviter = "@Spam:Evil.example"
	cases := []struct {
		name             string
		msc4380, msc4155 string // "" means absent
		enabled          bool
		want             Rule
		wantErr          bool
	}{
		{"nothing", "", "", true, Allow, false},
		{"4380 blocks", `{"default_action":"block"}`, "", true, Block, false},
		{"4380 anything else allows", `{"default_action":"ignore"}`, "", true, Allow, false},
		{"4380 over 4155", `{"default_action":"allow"}`, `{"blocked_servers":["evil.example"]}`, true, Allow, false},
		// #20476 (v1.166.0).
		{"empty 4380 lets 4155 apply", `{}`, `{"blocked_servers":["evil.example"]}`, true, Block, false},
		{"empty 4380, 4155 disabled", `{}`, `{"blocked_servers":["evil.example"]}`, false, Allow, false},
		{"4380 a list raises", `[1]`, "", true, Allow, true},
		{"4380 an empty list falls through", `[]`, `{"ignored_users":["@spam:*"]}`, true, Ignore, false},
		// MSC4155: case-insensitive globs, users before servers, Allow, Ignore, Block.
		{"4155 ignores a user", "", `{"ignored_users":["@spam:*"]}`, true, Ignore, false},
		{"4155 allow beats block", "", `{"allowed_users":["@spam:evil.example"],"blocked_users":["*"]}`, true, Allow, false},
		{"4155 user before server", "", `{"blocked_users":["@spam:*"],"allowed_servers":["*"]}`, true, Block, false},
		{"4155 ignore before block", "", `{"ignored_servers":["evil.*"],"blocked_servers":["*"]}`, true, Ignore, false},
		{"4155 skips bad patterns", "", `{"ignored_users":["", 3, null],"blocked_users":"*"}`, true, Allow, false},
		{"4155 empty", "", `{}`, true, Allow, false},
		{"4155 a truthy non-object raises", "", `"x"`, true, Allow, true},
		{"4155 a falsy non-object allows", "", `""`, true, Allow, false},
	}
	for _, c := range cases {
		got, err := Load([]byte(c.msc4380), c.msc4380 != "", []byte(c.msc4155), c.msc4155 != "", c.enabled).Rule(inviter)
		if (err != nil) != c.wantErr || (err == nil && got != c.want) {
			t.Errorf("%s: got %v, %v; want %v, err %v", c.name, got, err, c.want, c.wantErr)
		}
		get := func(typ string) ([]byte, bool, error) {
			v := map[string]string{MSC4380Type: c.msc4380, MSC4155Type: c.msc4155}[typ]
			return []byte(v), v != "", nil
		}
		f, _ := Fetch(get, c.enabled)
		got2, err2 := f.Rule(inviter)
		if got2 != got || (err2 != nil) != (err != nil) {
			t.Errorf("%s: Fetch gave %v, %v; Load %v, %v", c.name, got2, err2, got, err)
		}
	}
}

func TestPatternLengthIsCodePoints(t *testing.T) {
	// 128 two-byte characters: 256 bytes, 128 code points, so it is kept.
	p := ""
	for i := 0; i < 127; i++ {
		p += "é"
	}
	p += "*"
	c := Load(nil, false, []byte(`{"ignored_servers":["`+p+`"]}`), true, true)
	if r, _ := c.Rule("@a:" + p[:len(p)-1] + "x"); r != Ignore {
		t.Errorf("a 128-character pattern was dropped")
	}
}

func TestMSC4155RaisesOnABadInviter(t *testing.T) {
	c := Load(nil, false, []byte(`{}`), true, true)
	if _, err := c.Rule("nobody"); err == nil {
		t.Error("UserID.from_string accepted a sigil-less ID")
	}
	if _, err := Load(nil, false, nil, false, true).Rule("nobody"); err != nil {
		t.Error("AllowAll parsed the inviter")
	}
}
