package store

import (
	"context"
	"fmt"
	"slices"

	"github.com/l33tdawg/sage/internal/memory"
)

type TaskSlotStore interface {
	ReorderTaskSlots(ctx context.Context, status memory.TaskStatus, expected, ordered []string) error
}

// The legacy board sends a prefix. The explorer sends a permutation of
// specific slots. Check their relative order inside the write transaction;
// a hidden row, even outside the response window, must keep its position.
func taskSlotOrder(all, expected, ordered []string, status memory.TaskStatus) ([]string, error) {
	selected := make(map[string]bool, len(ordered))
	for _, id := range ordered {
		if selected[id] {
			return nil, fmt.Errorf("duplicate task in board order: %s", id)
		}
		selected[id] = true
	}
	current := make([]string, 0, len(ordered))
	for _, id := range all {
		if selected[id] {
			current = append(current, id)
		}
	}
	if len(current) != len(ordered) {
		return nil, fmt.Errorf("not all tasks are board cards in %s", status)
	}
	if expected != nil && !slices.Equal(current, expected) {
		return nil, fmt.Errorf("task order changed")
	}
	final := make([]string, 0, len(all))
	if expected == nil {
		final = append(final, ordered...)
	}
	next := 0
	for _, id := range all {
		if !selected[id] {
			final = append(final, id)
		} else if expected != nil {
			final = append(final, ordered[next])
			next++
		}
	}
	return final, nil
}
