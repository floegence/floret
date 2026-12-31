package runtime

import "github.com/floegence/floret/v7/internal/session"

// NewObjectModelContextSectionV1 declares a complete JSON object eligible for
// top-level field updates in provider history. identityField names a required
// non-empty string. The durable Text contains a versioned declaration and the
// entire value. Pass the returned section unchanged in complete snapshots.
func NewObjectModelContextSectionV1(key, title, identityField string, value []byte) (ModelContextSection, error) {
	section, err := session.NewObjectContextV1(key, title, identityField, value)
	return ModelContextSection(section), err
}
