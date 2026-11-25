package pushcheck

import (
	"context"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/inviterule"
)

// inviteAllowed is get_invite_config_for_user(invitee).get_invite_rule(
// inviter) == InviteRule.ALLOW (bulk_push_rule_evaluator.py).
func (s *Evaluator) inviteAllowed(ctx context.Context, invitee, inviter string) (bool, error) {
	get := func(typ string) ([]byte, bool, error) { return s.st.AccountData(ctx, invitee, typ) }
	c, err := inviterule.Fetch(get, s.cfg != nil && s.cfg.MSC4155)
	if err != nil {
		return false, err
	}
	r, err := c.Rule(inviter)
	return r == inviterule.Allow, err
}
