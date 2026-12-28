package connector

import "testing"

func TestPreviewBounds(t *testing.T) {
	items := []previewText{{"a", "one", 3}, {"a", "dup", 3}, {"b", "two", 1}, {"c", "new", 4}, {"d", "", 1}}
	got := selectPreview(items, 3)
	if len(got) != 2 || got[0].id != "b" || got[1].body != "one" {
		t.Fatal("expected unique older texts in chronological order")
	}
}
