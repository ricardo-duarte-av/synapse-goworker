package handlers

import (
	"context"
	"testing"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/inviterule"
)

// The caller's invite config, as sync reads it: an MSC4155 config IGNOREs
// an inviter only with msc4155_enabled, and an empty MSC4380 one (an MSC3391
// delete) does not hide it (v1.166.0).
func TestInviteConfigFromAccountData(t *testing.T) {
	f := newStateFixture(t)
	f.exec(`INSERT INTO account_data (user_id, account_data_type, stream_id, content) VALUES
		('@carol:example.org', 'm.invite_permission_config', 1001, '{}'),
		('@carol:example.org', 'org.matrix.msc4155.invite_permission_config', 1002, '{"ignored_users":["@alice:*"]}'),
		('@dave:example.org', 'm.invite_permission_config', 1003, '{"default_action":"block"}')`)
	ctx := context.Background()
	d := f.deps
	for _, c := range []struct {
		user    string
		enabled bool
		want    bool
	}{
		{"@carol:example.org", true, true},
		{"@carol:example.org", false, false},
		{"@dave:example.org", true, false}, // BLOCK is not IGNORE
		{"@erin:example.org", true, false},
	} {
		d.MSC4155Enabled = c.enabled
		got, err := inviteRules(ctx, d, c.user).Ignores("@alice:example.org")
		if err != nil || got != c.want {
			t.Errorf("%s (msc4155 %v): %v, %v; want %v", c.user, c.enabled, got, err, c.want)
		}
	}
	cfg, err := d.Store.InviteConfig(ctx, "@dave:example.org", true)
	if err != nil {
		t.Fatal(err)
	}
	if r, _ := cfg.Rule("@alice:example.org"); r != inviterule.Block {
		t.Errorf("dave: %v", r)
	}
}
