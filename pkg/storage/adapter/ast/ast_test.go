package ast

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSubproblemIsFrontier(t *testing.T) {
	tests := []struct {
		name string
		subp Subproblem
		want bool
	}{
		{name: "weight_1_no_conditions", subp: Subproblem{Weight: 1}, want: false},
		{name: "weight_2_no_conditions", subp: Subproblem{Weight: 2}, want: false},
		{name: "weight_3_no_conditions", subp: Subproblem{Weight: 3}, want: true},
		{name: "weight_1_with_conditions", subp: Subproblem{Weight: 1, HasConditions: true}, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.subp.IsFrontier())
		})
	}
}
