package provider

import (
	"bytes"
	"crypto/sha256"
	"encoding"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"strings"
)

const responsesHistoryMaxBytes = 8 << 20

// ResponsesHistoryOptions identifies an adapter's native Responses state.
// Kind and ID must match its persisted state contract. FunctionNamespace is
// empty for ordinary Responses and explicit for namespaced function calls.
// The Gateway identity remains responsible for model/account/endpoint isolation.
type ResponsesHistoryOptions struct {
	Kind              string
	ID                string
	FunctionNamespace string
}

// ResponsesHistory is an immutable preparation of native output bound to the
// exact rendered canonical input. It owns no transport and executes no tools.
// Use Input for complete replay and estimation; Continuation is optional only
// when the endpoint and request reuse policy allow server-side continuation.
type ResponsesHistory struct {
	readOnly          bool
	options           ResponsesHistoryOptions
	canonical         []json.RawMessage
	records           []responsesHistoryRecord
	input             []json.RawMessage
	responseID        string
	continuationStart int
}

// This envelope also reads the published Redeven ChatGPT native_output format.
// Keep its field names and canonical fingerprints stable throughout v7.
type responsesHistoryRecord struct {
	Start   int               `json:"start"`
	Prefix  string            `json:"prefix"`
	Visible []json.RawMessage `json:"visible"`
	Output  []json.RawMessage `json:"output"`
}

// PrepareResponsesHistory validates previous opaque state and replaces exactly
// matching canonical output segments with their original provider items. A
// changed prefix (compaction or fork) drops that suffix, including its response
// ID; a changed visible segment under an unchanged prefix fails explicitly.
// Nil previous state starts a new history. Callers must enforce ReusePolicy
// before supplying or retaining state, especially for supplemental secrets.
func PrepareResponsesHistory(options ResponsesHistoryOptions, canonical []json.RawMessage, previous *State) (*ResponsesHistory, error) {
	return prepareResponsesHistory(options, canonical, previous, false)
}

// PrepareCompaction validates the canonical items through a complete cut.
// Current ends with the writer directive. For subsequent batches it starts
// with a candidate checkpoint, followed by new history. Consumed and fragmented
// are prior canonical items and the unsplit source of any fragments. These
// validation inputs are excluded from the returned read-only model input.
func (options ResponsesHistoryOptions) PrepareCompaction(current, consumed, fragmented []json.RawMessage, previous *State) (*ResponsesHistory, error) {
	first := 0
	if len(consumed) > 0 {
		first = 1
	}
	if len(current) < first+2 {
		return nil, &ResponsesHistoryError{Code: "invalid_boundary"}
	}
	input, err := normalizeResponsesItems(current)
	if err != nil {
		return nil, err
	}
	batch := input[first : len(input)-1]
	if len(fragmented) > 0 {
		batch = fragmented
	}
	native, err := options.compactionInput(consumed, batch, previous, len(fragmented) > 0)
	if err != nil {
		return nil, err
	}
	if len(fragmented) == 0 {
		input = append(append(input[:first:first], native...), input[len(input)-1])
	}
	return &ResponsesHistory{input: input, continuationStart: -1, readOnly: true}, nil
}

func (options ResponsesHistoryOptions) compactionInput(consumed, batch []json.RawMessage, previous *State, fragmented bool) ([]json.RawMessage, error) {
	if previous != nil && previous.ReusePolicy != StateReuseCanonicalHistory {
		return nil, &ResponsesHistoryError{Code: "unsupported_policy"}
	}
	canonical := append(consumed[:len(consumed):len(consumed)], batch...)
	h, err := prepareResponsesHistory(options, canonical, previous, true)
	if err != nil {
		return nil, err
	}
	start := len(consumed)
	for _, record := range h.records {
		if record.Start >= len(consumed) {
			if fragmented {
				for _, item := range record.Output {
					var entry struct{ Type string }
					if err := json.Unmarshal(item, &entry); err != nil || entry.Type == "web_search_call" {
						return nil, &ResponsesHistoryError{Code: "invalid_boundary"}
					}
				}
			}
			continue
		}
		if record.Start+len(record.Visible) > len(consumed) {
			return nil, &ResponsesHistoryError{Code: "invalid_boundary"}
		}
		start += len(record.Output) - len(record.Visible)
	}
	if fragmented {
		return nil, nil
	}
	return h.input[start:], nil
}

func prepareResponsesHistory(options ResponsesHistoryOptions, canonical []json.RawMessage, previous *State, compact bool) (*ResponsesHistory, error) {
	if strings.TrimSpace(options.Kind) == "" || strings.TrimSpace(options.ID) == "" {
		return nil, &ResponsesHistoryError{Code: "missing_identity"}
	}
	normalized, err := normalizeResponsesItems(canonical)
	if err != nil {
		return nil, err
	}
	h := &ResponsesHistory{options: options, canonical: normalized, records: []responsesHistoryRecord{}, continuationStart: -1}
	records := []responsesHistoryRecord{}
	if previous != nil {
		if previous.Kind != options.Kind || previous.ID != options.ID {
			return nil, &ResponsesHistoryError{Code: "incompatible_identity"}
		}
		if previous.ReusePolicy != StateReuseExactSurface && previous.ReusePolicy != StateReuseCanonicalHistory {
			return nil, &ResponsesHistoryError{Code: "unsupported_policy"}
		}
		for key := range previous.Attributes {
			if key != "native_output" && key != "response_id" {
				return nil, &ResponsesHistoryError{Code: "unsupported_attribute"}
			}
		}
		raw := previous.Attributes["native_output"]
		if len(raw) > responsesHistoryMaxBytes {
			return nil, &ResponsesHistoryError{Code: "state_limit"}
		}
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err = decoder.Decode(&records); err != nil || records == nil {
			return nil, &ResponsesHistoryError{Code: "invalid_records"}
		}
		if decoder.Decode(new(any)) != io.EOF {
			return nil, &ResponsesHistoryError{Code: "trailing_data"}
		}
		if id, ok := previous.Attributes["response_id"]; ok {
			if !validResponsesResponseID(id) {
				return nil, &ResponsesHistoryError{Code: "invalid_response_id"}
			}
			h.responseID = id
		}
	}
	cursor, previousEnd := 0, 0
	pruned := false
	var originalPrefix, currentPrefix responsesPrefix
	originalCursor := 0
	for recordIndex, record := range records {
		if record.Start < previousEnd || record.Start < 0 || len(record.Prefix) != 64 || len(record.Output) == 0 {
			return nil, &ResponsesHistoryError{Code: "invalid_record"}
		}
		// Bound arithmetic independently of untrusted integer values.
		if record.Start > int(^uint(0)>>1)-len(record.Visible) {
			return nil, &ResponsesHistoryError{Code: "invalid_boundary"}
		}
		previousEnd = record.Start + len(record.Visible)
		if err = validateResponsesOutput(record.Output, options.FunctionNamespace); err != nil {
			return nil, err
		}
		visible, normalizeErr := normalizeResponsesItems(record.Visible)
		if normalizeErr != nil {
			return nil, normalizeErr
		}
		// Published split bindings use the original canonical coordinates. Rebuild
		// only already-proven segments when validating a later prefix; never scan
		// for a matching answer elsewhere in the conversation.
		start := record.Start - originalCursor + cursor
		if compact && !pruned && start == len(normalized) && len(visible) == 0 {
			return nil, &ResponsesHistoryError{Code: "invalid_boundary"}
		}
		if pruned || start > len(normalized) || compact && start == len(normalized) {
			pruned = true
			continue
		}
		originalPrefix.append(normalized[cursor:start])
		originalDigest, err := originalPrefix.fingerprint()
		if err != nil {
			return nil, err
		}
		if originalDigest != record.Prefix {
			// Do not publish a summary that silently omits a native receipt.
			if compact {
				return nil, &ResponsesHistoryError{Code: "prefix_mismatch", RecordIndex: &recordIndex, CanonicalIndex: &start}
			}
			pruned = true
			continue
		}
		matched, ok := matchResponsesVisible(normalized[start:], visible, record.Output)
		if !ok {
			available := len(normalized) - start
			expected := len(visible)
			return nil, &ResponsesHistoryError{Code: "visible_mismatch", RecordIndex: &recordIndex, CanonicalIndex: &start, ExpectedItems: &expected, AvailableItems: &available, Fields: responsesVisibleConflictFields(visible, normalized[start:])}
		}
		end := start + len(matched)
		originalPrefix.append(visible)
		originalCursor = record.Start + len(visible)
		currentPrefix.append(normalized[cursor:start])
		currentDigest, err := currentPrefix.fingerprint()
		if err != nil {
			return nil, err
		}
		record.Start, record.Prefix, record.Visible = start, currentDigest, matched
		currentPrefix.append(normalized[start:end])
		h.input = append(h.input, normalized[cursor:start]...)
		h.input = append(h.input, record.Output...)
		h.records = append(h.records, record)
		cursor = end
	}
	h.input = append(h.input, normalized[cursor:]...)
	if compact || pruned || len(records) == 0 {
		h.responseID = ""
	} else if h.responseID != "" {
		h.continuationStart = cursor
	}
	return h, nil
}

// Input returns detached complete native history, including hosted search and
// reasoning output. It must remain available even when continuation is selected.
func (h *ResponsesHistory) Input() []json.RawMessage { return cloneResponsesItems(h.input) }

// Continuation returns the response ID and only the canonical input after that
// response. An empty ID means no valid server continuation is available. This
// method never probes an endpoint or retries a failed request.
func (h *ResponsesHistory) Continuation() (string, []json.RawMessage) {
	if h.responseID == "" || h.continuationStart < 0 {
		return "", nil
	}
	return h.responseID, cloneResponsesItems(h.canonical[h.continuationStart:])
}

// Commit binds a confirmed terminal response's output to its canonical visible
// projection. The returned opaque State must be committed with that projection.
// An empty responseID permits stateless replay on endpoints without response IDs.
// A terminal incomplete response may retain its exact snapshot for length
// continuation. An interrupted stream or failed response must not be committed.
// The adapter validates terminal evidence; the Engine owns finish disposition
// and canonical publication. Neither h nor inputs mutate.
func (h *ResponsesHistory) Commit(responseID string, visible, output []json.RawMessage) (*State, error) {
	if h.readOnly {
		return nil, &ResponsesHistoryError{Code: "unsupported_policy"}
	}
	if responseID != "" && !validResponsesResponseID(responseID) {
		return nil, &ResponsesHistoryError{Code: "invalid_response_id"}
	}
	if len(output) == 0 {
		return nil, &ResponsesHistoryError{Code: "missing_output"}
	}
	if err := validateResponsesOutput(output, h.options.FunctionNamespace); err != nil {
		return nil, err
	}
	normalized, err := normalizeResponsesItems(visible)
	if err != nil {
		return nil, err
	}
	records := append([]responsesHistoryRecord(nil), h.records...)
	records = append(records, responsesHistoryRecord{Start: len(h.canonical), Prefix: responsesFingerprint(h.canonical), Visible: normalized, Output: cloneResponsesItems(output)})
	raw, err := json.Marshal(records)
	if err != nil {
		return nil, err
	}
	if len(raw) > responsesHistoryMaxBytes {
		return nil, &ResponsesHistoryError{Code: "state_limit"}
	}
	attrs := map[string]string{"native_output": string(raw)}
	if responseID != "" {
		attrs["response_id"] = responseID
	}
	return &State{Kind: h.options.Kind, ID: h.options.ID, ReusePolicy: StateReuseCanonicalHistory, Attributes: attrs}, nil
}

func validResponsesResponseID(id string) bool {
	return strings.TrimSpace(id) != "" && len(id) <= 512 && !strings.ContainsAny(id, "\r\n")
}
func responsesFingerprint(items []json.RawMessage) string {
	raw, _ := json.Marshal(items)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

type responsesPrefix struct {
	digest hash.Hash
}

func (prefix *responsesPrefix) append(normalized []json.RawMessage) {
	for _, item := range normalized {
		if prefix.digest == nil {
			prefix.digest = sha256.New()
			prefix.digest.Write([]byte{'['})
		} else {
			prefix.digest.Write([]byte{','})
		}
		prefix.digest.Write(item)
	}
}

func (prefix *responsesPrefix) fingerprint() (string, error) {
	if prefix.digest == nil {
		return fmt.Sprintf("%x", sha256.Sum256([]byte("[]"))), nil
	}
	state, err := prefix.digest.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return "", err
	}
	closed := sha256.New()
	if err := closed.(encoding.BinaryUnmarshaler).UnmarshalBinary(state); err != nil {
		return "", err
	}
	closed.Write([]byte{']'})
	return fmt.Sprintf("%x", closed.Sum(nil)), nil
}
func cloneResponsesItems(items []json.RawMessage) []json.RawMessage {
	out := make([]json.RawMessage, len(items))
	for i, item := range items {
		out[i] = bytes.Clone(item)
	}
	return out
}
func normalizeResponsesItems(items []json.RawMessage) ([]json.RawMessage, error) {
	out := make([]json.RawMessage, 0, len(items))
	for _, raw := range items {
		var item map[string]json.RawMessage
		if json.Unmarshal(raw, &item) != nil || item == nil {
			return nil, &ResponsesHistoryError{Code: "invalid_item"}
		}
		encoded, err := json.Marshal(item)
		if err != nil {
			return nil, err
		}
		out = append(out, encoded)
	}
	return out, nil
}
func validateResponsesOutput(items []json.RawMessage, namespace string) error {
	for _, raw := range items {
		var item struct {
			Type      string `json:"type"`
			Namespace string `json:"namespace"`
		}
		if json.Unmarshal(raw, &item) != nil {
			return &ResponsesHistoryError{Code: "invalid_output"}
		}
		switch item.Type {
		case "reasoning", "message", "web_search_call":
		case "function_call":
			if item.Namespace != namespace {
				return &ResponsesHistoryError{Code: "unexpected_namespace"}
			}
		default:
			return &ResponsesHistoryError{Code: "unsupported_output"}
		}
	}
	return nil
}
