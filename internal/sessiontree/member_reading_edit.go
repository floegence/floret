package sessiontree

import (
	"encoding/json"
	"errors"
	"regexp"
	"strconv"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
)

type ReadingEdit struct {
	DisplayName string `json:"display_name,omitempty"`
	Files       int    `json:"files,omitempty"`
	Line        int    `json:"line,omitempty"`
	Additions   *int   `json:"additions,omitempty"`
	Deletions   *int   `json:"deletions,omitempty"`
}

var readingHunk = regexp.MustCompile(`(?m)^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@`)

func attachReadingEdit(journal *member.Journal, detail *memberWindowDetail) error {
	if detail.Activity == nil || detail.Renderer != "patch" && (detail.Renderer != "file" || detail.Operation != "write") {
		return nil
	}
	activity, err := loadMemberActivity(journal, Entry{ID: detail.Activity.ID})
	if err != nil {
		return err
	}
	var readErr error
	text := func(path string, limit int) string {
		if readErr != nil {
			return ""
		}
		node, err := activity.node(path)
		if errors.Is(err, ErrEntryNotFound) {
			return ""
		}
		if err != nil {
			readErr = err
			return ""
		}
		if node.Kind != "string" || node.Bytes == 0 {
			return ""
		}
		value, err := activity.text(path, node, 0, limit)
		readErr = err
		return value
	}
	number := func(key string) *int {
		if readErr != nil {
			return nil
		}
		node, err := activity.node("/payload/" + key)
		if errors.Is(err, ErrEntryNotFound) {
			return nil
		}
		if err != nil {
			readErr = err
			return nil
		}
		var value int
		if json.Unmarshal(node.Scalar, &value) != nil || value < 0 {
			readErr = ErrAuthorityCorrupt
			return nil
		}
		return &value
	}
	prefix := "/payload/"
	if detail.Renderer == "patch" {
		prefix += "mutations/0/"
	}
	edit := &ReadingEdit{DisplayName: text(prefix+"display_name", 512), Additions: number("additions"), Deletions: number("deletions")}
	if count := number("files_changed"); count != nil {
		edit.Files = *count
	}
	if matches := readingHunk.FindStringSubmatch(text(prefix+"unified_diff", 1024)); len(matches) == 3 {
		edit.Line, _ = strconv.Atoi(matches[2])
		if edit.Line == 0 {
			edit.Line, _ = strconv.Atoi(matches[1])
		}
	}
	if readErr == nil && (edit.DisplayName != "" || edit.Files != 0 || edit.Additions != nil || edit.Deletions != nil) {
		detail.Edit = edit
	}
	return readErr
}
