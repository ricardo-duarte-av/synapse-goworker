package handlers

import (
	"context"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/inviterule"
)

// inviteRules is the caller's get_invite_config_for_user, read the first
// time an invite needs judging: sync drops an invite whose inviter the
// config IGNOREs, after the ignore list.
func inviteRules(ctx context.Context, d Deps, userID string) *inviterule.Lazy {
	return &inviterule.Lazy{Load: func() (*inviterule.Config, error) {
		return d.Store.InviteConfig(ctx, userID, d.MSC4155Enabled)
	}}
}
