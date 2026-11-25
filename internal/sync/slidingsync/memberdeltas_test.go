package slidingsync

import (
	"reflect"
	"testing"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/store"
)

// The cases of Synapse's test_extension_e2ee.py and test_keys.py for #20487
// (v1.166.0), plus the transitions the loop handled before it.
func TestClassifyMemberDeltas(t *testing.T) {
	d := func(user, m, prev string) store.MemberDelta {
		return store.MemberDelta{UserID: user, Membership: m, PrevMembership: prev, HasEvent: m != ""}
	}
	cases := []struct {
		name      string
		deltas    []store.MemberDelta
		new, left []string
	}{
		{"invite then join", []store.MemberDelta{d("@a", "join", "invite")}, []string{"@a"}, nil},
		{"knock then join", []store.MemberDelta{d("@a", "join", "knock")}, []string{"@a"}, nil},
		{"invite, join, leave in one window", []store.MemberDelta{
			d("@a", "invite", ""), d("@a", "join", "invite"), d("@a", "leave", "join"),
		}, nil, []string{"@a"}},
		{"profile change", []store.MemberDelta{d("@a", "join", "join")}, nil, nil},
		{"join from nothing", []store.MemberDelta{d("@a", "join", "")}, []string{"@a"}, nil},
		{"join from leave", []store.MemberDelta{d("@a", "join", "leave")}, []string{"@a"}, nil},
		{"invite from nothing", []store.MemberDelta{d("@a", "invite", "")}, []string{"@a"}, nil},
		{"knock then invite", []store.MemberDelta{d("@a", "invite", "knock")}, nil, nil},
		{"join then invite", []store.MemberDelta{d("@a", "invite", "join")}, nil, nil},
		{"removal", []store.MemberDelta{d("@a", "", "join")}, nil, []string{"@a"}},
		{"leave then rejoin", []store.MemberDelta{d("@a", "leave", "join"), d("@a", "join", "leave")}, []string{"@a"}, nil},
	}
	set := func(xs []string) map[string]bool {
		m := map[string]bool{}
		for _, x := range xs {
			m[x] = true
		}
		return m
	}
	for _, c := range cases {
		gotNew, gotLeft := classifyMemberDeltas(c.deltas)
		if !reflect.DeepEqual(gotNew, set(c.new)) || !reflect.DeepEqual(gotLeft, set(c.left)) {
			t.Errorf("%s: new %v left %v, want new %v left %v", c.name, gotNew, gotLeft, c.new, c.left)
		}
	}
}
