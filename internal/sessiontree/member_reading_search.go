package sessiontree

import (
	"context"
	"strings"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type ReadingWebSearch struct {
	Query       string `json:"query,omitempty"`
	QueryCount  int    `json:"query_count,omitempty"`
	Pattern     string `json:"pattern,omitempty"`
	SourceCount *int   `json:"source_count,omitempty"`
}

func attachReadingToolHeading(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, id string, detail *memberWindowDetail) error {
	if detail.Renderer != "web_search" || detail.Activity == nil {
		return attachReadingEdit(member.From(tx), detail)
	}
	item, err := itemActivityMember(ctx, tx, meta, id)
	if err != nil {
		return err
	}
	fields, _, err := memberActivitySelection(ctx, tx, meta, item)
	if err != nil {
		return err
	}
	heading := ReadingWebSearch{}
	text := func(key string) (string, error) {
		path := "/payload/" + key
		location, exists := fields[path]
		if !exists {
			return "", nil
		}
		field, err := describeActivityNode(ctx, tx, location, path)
		if err != nil || field.Kind != "string" {
			return "", err
		}
		return readActivitySummaryText(ctx, tx, location, field)
	}
	switch detail.Operation {
	case "", "search":
		query, err := text("query")
		if err != nil {
			return err
		}
		for line := range strings.SplitSeq(query, "\n") {
			if line = strings.TrimSpace(line); line != "" {
				if heading.QueryCount == 0 {
					heading.Query = readingSearchExcerpt(line)
				}
				heading.QueryCount++
			}
		}
	case "open_page", "find_in_page":
		detail.TargetURL, err = readingFetchTarget(ctx, tx, fields)
		if err != nil {
			return err
		}
		pattern, err := text("pattern")
		if err != nil {
			return err
		}
		heading.Pattern = readingSearchExcerpt(strings.TrimSpace(pattern))
	}
	if location, ok := fields["/payload/results"]; ok {
		field, err := describeActivityNode(ctx, tx, location, "/payload/results")
		if err != nil {
			return err
		}
		if field.Kind == "array" {
			heading.SourceCount = &field.Count
		}
	} else if string(fields["/payload/results_provided"].literal) == "true" || fields["/payload/results_provided"].fact.NonZero {
		count := 0
		heading.SourceCount = &count
	}
	if heading != (ReadingWebSearch{}) {
		detail.WebSearch = &heading
	}
	return nil
}

func readingSearchExcerpt(text string) string {
	const limit = 160
	runes := []rune(text)
	if len(runes) > limit {
		return string(runes[:limit]) + "…"
	}
	return text
}
