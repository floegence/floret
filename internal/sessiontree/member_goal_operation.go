package sessiontree

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

type ReadingGoalOperation struct {
	Operation string `json:"operation"`
	Version   int64  `json:"version"`
	Applied   bool   `json:"applied"`
	Outcome   string `json:"outcome,omitempty"`
}

func readingGoalOperation(ctx context.Context, tx spi.ReadTx, fields map[string]activitySourceLocation) (*ReadingGoalOperation, error) {
	goal, ok := fields["/payload/goal"]
	if !ok {
		return nil, nil
	}
	var result ReadingGoalOperation
	for _, key := range []string{"operation", "version", "applied", "outcome"} {
		location := goal
		location.path += "/" + key
		field, err := describeActivityNode(ctx, tx, location, location.path)
		if errors.Is(err, ErrEntryNotFound) && (key == "applied" || key == "outcome") {
			continue
		}
		if err != nil {
			return nil, err
		}
		switch key {
		case "version":
			if json.Unmarshal(field.Value, &result.Version) != nil || result.Version < 0 {
				return nil, ErrAuthorityCorrupt
			}
		case "applied":
			if json.Unmarshal(field.Value, &result.Applied) != nil {
				return nil, ErrAuthorityCorrupt
			}
		default:
			if field.Kind != "string" || field.Bytes > 16 {
				return nil, ErrAuthorityCorrupt
			}
			value, err := readActivitySummaryText(ctx, tx, location, field)
			if err != nil {
				return nil, err
			}
			if key == "operation" {
				result.Operation = value
			} else {
				result.Outcome = value
			}
		}
	}
	return &result, nil
}
