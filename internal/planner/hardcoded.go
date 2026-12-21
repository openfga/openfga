package planner

import (
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/openfga/openfga/pkg/storage/cache/keys"
)

// HardcodedPlanner is a Manager that always selects strategies by a fixed order of preference,
// ignoring observed latencies. This is used in tests to force a specific strategy to run.
// It records each selection so tests can verify which strategies actually ran.
type HardcodedPlanner struct {
	preference []string

	mu       sync.Mutex
	selected map[string]int
}

var (
	_ Manager  = (*HardcodedPlanner)(nil)
	_ Selector = (*HardcodedPlanner)(nil)
)

// NewHardcodedPlanner returns a HardcodedPlanner that, for every key, selects the first strategy in
// preference that is among the candidates.
func NewHardcodedPlanner(preference ...string) *HardcodedPlanner {
	return &HardcodedPlanner{preference: preference, selected: map[string]int{}}
}

// GetPlanSelector returns the planner itself, since selection does not depend on the key.
func (p *HardcodedPlanner) GetPlanSelector(_ keys.Key) Selector {
	return p
}

// Stop is a no-op; HardcodedPlanner holds no background resources.
func (p *HardcodedPlanner) Stop() {}

// Select returns the first strategy in preference that is among resolvers, recording the selection.
// It panics if none of the preferred strategies are candidates.
func (p *HardcodedPlanner) Select(resolvers map[string]*PlanConfig) *PlanConfig {
	for _, name := range p.preference {
		if plan, ok := resolvers[name]; ok {
			p.mu.Lock()
			p.selected[name]++
			p.mu.Unlock()
			return plan
		}
	}
	panic(fmt.Sprintf("planner: none of the preferred strategies %v are candidates", p.preference))
}

func (p *HardcodedPlanner) UpdateStats(_ *PlanConfig, _ time.Duration) {}

// Selected returns how many times each strategy has been selected.
func (p *HardcodedPlanner) Selected() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return maps.Clone(p.selected)
}
