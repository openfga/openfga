package planner

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHardcodedPlanner_Select(t *testing.T) {
	candidates := map[string]*PlanConfig{
		"default": {Name: "default"},
		"weight2": {Name: "weight2"},
	}

	tests := []struct {
		name       string
		preference []string
		candidates map[string]*PlanConfig
		expected   string
	}{
		{
			name:       "first_preference_is_candidate",
			preference: []string{"weight2", "default"},
			candidates: candidates,
			expected:   "weight2",
		},
		{
			name:       "falls_through_to_next_preference",
			preference: []string{"recursive", "default"},
			candidates: candidates,
			expected:   "default",
		},
		{
			name:       "single_preference",
			preference: []string{"default"},
			candidates: candidates,
			expected:   "default",
		},
		{
			name:       "only_default_candidate",
			preference: []string{"weight2", "recursive", "default"},
			candidates: map[string]*PlanConfig{"default": {Name: "default"}},
			expected:   "default",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := NewHardcodedPlanner(tc.preference...)
			selector := p.GetPlanSelector(testPlanKey("key"))

			// repeated selections, including after stats updates, never change the choice
			for range 10 {
				plan := selector.Select(tc.candidates)
				require.Equal(t, tc.expected, plan.Name)
				selector.UpdateStats(plan, time.Duration(0))
			}
			require.Equal(t, map[string]int{tc.expected: 10}, p.Selected())
		})
	}
}
