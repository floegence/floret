package session

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// The declaration lives in the existing text slot. Even a reader that only
// understands whole sections retains the full value and its projection version.
type objectContextV1 struct {
	IDField string          `json:"$floret.object.v1"`
	Value   json.RawMessage `json:"value"`
}

type contextPatch struct {
	Key      string                     `json:"key"`
	Identity map[string]json.RawMessage `json:"identity"`
	Set      map[string]json.RawMessage `json:"set,omitempty"`
	Unset    []string                   `json:"unset,omitempty"`
}

func (o objectContextV1) fields() (map[string]json.RawMessage, bool) {
	var fields map[string]json.RawMessage
	var id string
	if o.IDField == "" || strings.TrimSpace(o.IDField) != o.IDField || !utf8.ValidString(o.IDField) || !jsontext.Value(o.Value).IsValid() || json.Unmarshal(o.Value, &fields) != nil || json.Unmarshal(fields[o.IDField], &id) != nil || strings.TrimSpace(id) == "" {
		return nil, false
	}
	return fields, true
}

func NewObjectContextV1(key, title, identityField string, value []byte) (ModelContextSection, error) {
	o := objectContextV1{identityField, value}
	if _, ok := o.fields(); !ok {
		return ModelContextSection{}, fmt.Errorf("model context object requires unique JSON names and a non-empty string identity")
	}
	raw, err := json.Marshal(o)
	if err != nil {
		return ModelContextSection{}, err
	}
	section := ModelContextSection{Key: key, Title: title, Text: string(raw)}
	if _, err = NormalizeModelContext(&ModelContextSnapshot{Sections: []ModelContextSection{section}}); err != nil {
		return ModelContextSection{}, err
	}
	return section, nil
}

// Recognize only the exact wire declaration produced by the constructor. In
// particular ordinary JSON, prose, and other versions remain opaque.
func declaredObject(text string) (objectContextV1, map[string]json.RawMessage) {
	var o objectContextV1
	if strings.HasPrefix(text, `{"$floret.object.v1":`) && json.Unmarshal([]byte(text), &o) == nil {
		if encoded, err := json.Marshal(o); err == nil && string(encoded) == text {
			if fields, ok := o.fields(); ok {
				return o, fields
			}
		}
	}
	return objectContextV1{}, nil
}

func contextChange(prior, next ModelContextSection) (string, string) {
	current, fields := declaredObject(next.Text)
	if fields != nil {
		next.Text = string(current.Value)
	}
	raw, _ := json.Marshal(next)
	full := string(raw)
	if fields == nil || prior.Title != next.Title {
		return full, ""
	}
	old, prev := declaredObject(prior.Text)
	id := current.IDField
	if old.IDField != id || !bytes.Equal(fields[id], prev[id]) {
		return full, ""
	}
	delta := contextPatch{Key: next.Key, Identity: map[string]json.RawMessage{id: fields[id]}, Set: map[string]json.RawMessage{}}
	for name, value := range fields {
		if !bytes.Equal(value, prev[name]) {
			delta.Set[name] = value
		}
		delete(prev, name)
	}
	for name := range prev {
		delta.Unset = append(delta.Unset, name)
	}
	if len(delta.Set)+len(delta.Unset) == 0 {
		return full, ""
	}
	slices.Sort(delta.Unset)
	patch, _ := json.Marshal(delta)
	if len(patch) >= len(full) {
		return full, ""
	}
	return full, string(patch)
}
