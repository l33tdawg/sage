package web

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The recall floor is set through CEREBRUM, and the value a node stores can be
// above a tier the write path produces without anyone choosing it deliberately:
// the save handler's own comment records that the input floor used to be 85, so a
// node that was saved once under that build carries a floor above the observation
// tier forever. The warning is what makes that visible where it is read and set.
func TestRecallFloorTierWarning(t *testing.T) {
	for _, tc := range []struct {
		percent  int
		mentions []string
		empty    bool
	}{
		{percent: 50, empty: true},
		{percent: 60, empty: true}, // exactly at the inference tier: the filter keeps records AT the floor
		{percent: 70, mentions: []string{"inferences"}},
		{percent: 80, mentions: []string{"inferences"}}, // at the observation tier: observations still pass
		{percent: 85, mentions: []string{"observations", "inferences"}},
		{percent: 96, mentions: []string{"facts", "observations", "inferences"}},
	} {
		warning := recallFloorTierWarning(tc.percent)
		if tc.empty {
			assert.Empty(t, warning, "floor %d hides no tier and must not warn", tc.percent)
			continue
		}
		for _, want := range tc.mentions {
			assert.True(t, strings.Contains(warning, want),
				"floor %d must name the %s tier it hides: %q", tc.percent, want, warning)
		}
		// The remedy is part of the message: an operator who sees this needs to
		// know the value is the cause and what the default is.
		assert.Contains(t, warning, "default is 70, which excludes 0.60 inferences")
		assert.Contains(t, warning, "tag or list lookup")
	}
}

func TestRecallDefaultsStaleEdit(t *testing.T) {
	h, db := newTestHandler(t)
	save := func(body string) int {
		w := httptest.NewRecorder()
		h.handleSaveRecallSettings(w, httptest.NewRequest("POST", "/", strings.NewReader(body)))
		return w.Code
	}
	assert.Equal(t, 200, save(`{"top_k":8,"min_confidence":60,"expected":{"top_k":5,"min_confidence":70}}`))
	assert.Equal(t, 409, save(`{"top_k":9,"min_confidence":85,"expected":{"top_k":8,"min_confidence":70}}`))
	prefs, err := db.GetAllPreferences(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, "8", prefs["recall_top_k"])
	assert.Equal(t, "60", prefs["recall_min_confidence"])
	// Older clients omit expected and rely on clamping.
	assert.Equal(t, 200, save(`{"top_k":25,"min_confidence":40}`))
	prefs, err = db.GetAllPreferences(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, "20", prefs["recall_top_k"])
	assert.Equal(t, "50", prefs["recall_min_confidence"])
}
