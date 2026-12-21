package sessiontree

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type readingTextHead struct {
	readableAssistant bool
	User              *readingUserHead `json:"user,omitempty"`
	Bytes             int              `json:"bytes"`
	InlineBytes       int              `json:"inline_bytes,omitempty"`
	Runes             int              `json:"runes"`
	Depth             int64            `json:"depth"`
	Started           *time.Time       `json:"started,omitempty"`
	Ended             *time.Time       `json:"ended,omitempty"`
	SourceCount       int              `json:"source_count,omitempty"`
	SourceBytes       int              `json:"source_bytes,omitempty"`
	SourceHash        []byte           `json:"source_hash,omitempty"`
}

type ReadingText struct {
	User                             ReadingUserDetails
	Attachments, References, Context int
	Bytes, SourceCount               int
	Text, DetailsHash                string
	Started, Ended                   *time.Time
	Sources                          []citation.Source
}

func (head *readingTextHead) addSources(journal *member.Journal, item string, sources []citation.Source) error {
	if len(sources) == 0 {
		return nil
	}
	sources = citation.Clone(sources)
	for index := range sources {
		source := &sources[index]
		if source.StartIndex != nil && source.EndIndex != nil {
			*source.StartIndex += head.Runes
			*source.EndIndex += head.Runes
		}
	}
	raw, err := json.Marshal(sources)
	if err != nil {
		return err
	}
	if err := journal.AppendTextRange(item, "sources", head.SourceCount, len(sources), raw, nil); err != nil {
		return err
	}
	digest := sha256.New()
	if head.SourceCount == 0 {
		prefix := []byte(`{"sources":[`)
		digest.Write(prefix)
		head.SourceBytes = len(prefix) + 2
	} else {
		if err := digest.(encoding.BinaryUnmarshaler).UnmarshalBinary(head.SourceHash); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		digest.Write([]byte(","))
		head.SourceBytes++
	}
	digest.Write(raw[1 : len(raw)-1])
	head.SourceCount += len(sources)
	head.SourceBytes += len(raw) - 2
	head.SourceHash, err = digest.(encoding.BinaryMarshaler).MarshalBinary()
	return err
}

func (head *readingTextHead) append(journal *member.Journal, entry Entry) error {
	item := entry.Message.ContentSourceID
	event, err := journal.Entry(entry.ID)
	if err != nil {
		return err
	}
	data, err := readMemberEntryData(journal, event)
	if err != nil {
		return err
	}
	if head.Bytes == 0 {
		head.Depth = entry.PathDepth
		head.Started, head.Ended, err = OutputTiming(entry)
		if err != nil {
			return err
		}
	}
	if err := head.addSources(journal, item, data.Facts.Message.Sources); err != nil {
		return err
	}
	text := data.Facts.Message.Content
	size, runes := len(text), utf8.RuneCountInString(text)
	var packed []byte
	var body *member.BodyRef
	if ref, ok := data.Bodies["content"]; ok {
		facts := data.Text["content"]
		if ref.End != int64(facts.Bytes) || facts.Runes <= 0 || facts.Runes > facts.Bytes {
			return ErrAuthorityCorrupt
		}
		body, size, runes = &ref, facts.Bytes, facts.Runes
		head.readableAssistant = head.readableAssistant || facts.NonSpace
	} else {
		packed = []byte(text)
		head.readableAssistant = head.readableAssistant || strings.TrimSpace(text) != ""
	}
	if err := journal.AppendTextRange(item, "content", head.Bytes, size, packed, body); err != nil {
		return err
	}
	head.Bytes += size
	head.Runes += runes
	if head.Bytes <= memberInlineFieldBytes {
		encoded, err := json.Marshal(text)
		if err != nil {
			return err
		}
		head.InlineBytes += len(encoded) - 2
	} else {
		head.InlineBytes = 0
	}
	return nil
}

func (head readingTextHead) store(journal *member.Journal, item string) error {
	raw, err := json.Marshal(head)
	if err != nil {
		return err
	}
	inline := head.InlineBytes
	if head.SourceBytes <= memberInlineFieldBytes {
		inline += head.SourceBytes
	}
	if head.User != nil {
		inline = len(raw)
	}
	return journal.SetTextHead(item, raw, inline, head.readableAssistant)
}

func updateReadingText(journal *member.Journal, entry Entry, create bool) error {
	item := entry.Message.ContentSourceID
	var head readingTextHead
	if !create {
		raw, err := journal.TextHead(item)
		if err != nil {
			return err
		}
		if err := decodeCanonicalBodyJSON(raw, &head); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
	}
	if err := head.append(journal, entry); err != nil {
		return err
	}
	return head.store(journal, item)
}

func readIndexedText(journal *member.Journal, node *ReadingPageNode, details bool) error {
	var head readingTextHead
	if err := decodeCanonicalBodyJSON(node.TextHead, &head); err != nil {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	if node.Role == "user" {
		return readIndexedUser(journal, node, head, details)
	}
	if head.User != nil || head.Bytes < 1 || head.Runes < 1 || head.Runes > head.Bytes || head.Depth < 1 || node.Role != "assistant" {
		return ErrAuthorityCorrupt
	}
	value := &ReadingText{Bytes: head.Bytes, Started: head.Started, Ended: head.Ended, SourceCount: head.SourceCount}
	node.Text, node.Depth = value, head.Depth
	if head.Bytes <= memberInlineFieldBytes {
		raw, err := journal.ReadTextRange(node.ID, 0, head.Bytes)
		if err != nil || !utf8.Valid(raw) {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		value.Text = string(raw)
	}
	if head.SourceBytes > memberInlineFieldBytes {
		digest := sha256.New()
		if err := digest.(encoding.BinaryUnmarshaler).UnmarshalBinary(head.SourceHash); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		digest.Write([]byte("]}"))
		value.DetailsHash = hex.EncodeToString(digest.Sum(nil))
		if !details {
			return nil
		}
	}
	if head.SourceCount == 0 {
		return nil
	}
	err := journal.VisitTextSources(node.ID, func(raw []byte) error {
		var sources []citation.Source
		if err := decodeCanonicalBodyJSON(raw, &sources); err != nil {
			return err
		}
		value.Sources = append(value.Sources, sources...)
		return nil
	})
	if err != nil || len(value.Sources) != head.SourceCount {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return nil
}

func (repo *BackendRepo) ReadIndexedTextRange(ctx context.Context, thread, item string, version member.NodeVersion, offset, size int, before bool) (string, error) {
	var text string
	err := repo.publishedReadingView(ctx, thread, func(tx spi.ReadTx, _ ThreadMeta, _ bool) error {
		journal := member.From(tx)
		if err := journal.VerifyNodeVersion(member.NodeKey{Kind: "item", ID: item}, version); err != nil {
			// Publication can retire the locator after the page read. Match the
			// missing-item result at that boundary without masking a missing
			// body or corrupt bytes after a successful version check.
			if errors.Is(err, spi.ErrNotFound) {
				return errors.Join(ErrEntryNotFound, err)
			}
			return err
		}
		encodedHead, err := journal.TextHead(item)
		if err != nil {
			return err
		}
		var head readingTextHead
		if err := decodeCanonicalBodyJSON(encodedHead, &head); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		if offset < 0 || size < 0 || size > 16<<10 || offset > head.Bytes || size > head.Bytes-offset {
			return spi.ErrInvalidArgument
		}
		var raw []byte
		if user := head.User; user != nil {
			if user.Body != nil {
				raw, err = journal.ReadBody(memberBodyClass(EntryUserMessage, "content"), *user.Body, int64(offset), size)
			} else if len(user.Text) == head.Bytes {
				raw = []byte(user.Text[offset : offset+size])
			} else {
				return ErrAuthorityCorrupt
			}
		} else {
			raw, err = journal.ReadTextRange(item, offset, size)
		}
		if err != nil {
			return err
		}
		if before {
			for skipped := 0; skipped < utf8.UTFMax-1 && len(raw) > 0 && !utf8.RuneStart(raw[0]); skipped++ {
				raw = raw[1:]
			}
		}
		if len(raw) > 0 && !utf8.RuneStart(raw[0]) {
			return spi.ErrInvalidArgument
		}
		for index := len(raw) - 1; index >= max(0, len(raw)-utf8.UTFMax); index-- {
			if utf8.RuneStart(raw[index]) {
				if !utf8.FullRune(raw[index:]) {
					if before {
						return spi.ErrInvalidArgument
					}
					raw = raw[:index]
				}
				break
			}
		}
		if !utf8.Valid(raw) {
			return ErrAuthorityCorrupt
		}
		text = string(raw)
		return nil
	})
	return text, err
}
