package embedding

// MaxInputRunes bounds semantic-model input. Large observations (audit logs,
// generated transcripts) remain intact in storage but only their leading
// context is embedded, preventing a single row from occupying a CPU model for
// tens of seconds and starving ordinary recall or repair work.
const MaxInputRunes = 1024

// BoundInput returns at most MaxInputRunes leading Unicode code points without
// splitting a multi-byte UTF-8 sequence. Short inputs are returned unchanged.
func BoundInput(text string) string {
	if len(text) <= MaxInputRunes {
		return text
	}
	count := 0
	for index := range text {
		if count == MaxInputRunes {
			return text[:index]
		}
		count++
	}
	return text
}

// BoundInputs returns a bounded copy of each input for batch providers.
func BoundInputs(texts []string) []string {
	if len(texts) == 0 {
		return texts
	}
	bounded := make([]string, len(texts))
	for i, text := range texts {
		bounded[i] = BoundInput(text)
	}
	return bounded
}
