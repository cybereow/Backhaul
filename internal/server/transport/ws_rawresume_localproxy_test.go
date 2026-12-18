package transport

import (
	"testing"

	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/stretchr/testify/require"
)

func TestLocalProxyReplayGrowerCapsWithoutOvercharging(t *testing.T) {
	budget := handlers.NewReplayBudget(16 << 20)
	grant := budget.Open(false)
	require.NotNil(t, grant)
	defer grant.Release()

	maxWindow := 2 << 20
	grow := localProxyReplayGrower(grant, maxWindow)

	cur := grant.Limit()
	for i := 0; i < 10; i++ {
		next := grow(cur)
		if next == cur {
			break
		}
		cur = next
	}
	require.LessOrEqual(t, cur, maxWindow)
	require.Equal(t, maxWindow, cur)
	// Next grow attempt must be a no-op and leave budget unchanged.
	usedBefore := budget.Used()
	require.Equal(t, cur, grow(cur))
	require.Equal(t, usedBefore, budget.Used())
}
