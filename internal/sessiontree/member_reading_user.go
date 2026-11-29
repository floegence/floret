package sessiontree

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
)

type ReadingUserDetails struct {
	Attachments []session.MessageAttachment  `json:"attachments,omitempty"`
	References  []session.MessageReference   `json:"references,omitempty"`
	Context     []session.MessageContextItem `json:"context,omitempty"`
}

type readingUserHead struct {
	Text        string             `json:"text,omitempty"`
	Body        *member.BodyRef    `json:"body,omitempty"`
	Details     ReadingUserDetails `json:"details,omitzero"`
	Digest      string             `json:"digest,omitempty"`
	Attachments int                `json:"attachments,omitempty"`
	References  int                `json:"references,omitempty"`
	Context     int                `json:"context,omitempty"`
}

func userDetails(message session.Message) ReadingUserDetails {
	return ReadingUserDetails{Attachments: message.Attachments, References: message.References, Context: message.Context}
}

func storeReadingUser(journal *member.Journal, item string) error {
	event, err := journal.Entry(item)
	if err != nil || event.Kind != string(EntryUserMessage) {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	data, err := readMemberEntryData(journal, event)
	if err != nil {
		return err
	}
	message := data.Facts.Message
	user := &readingUserHead{Text: message.Content, Details: userDetails(message)}
	head := readingTextHead{Bytes: len(user.Text), Depth: event.Depth, User: user}
	if body, ok := data.Bodies["content"]; ok {
		user.Body, head.Bytes = &body, int(body.End)
	}
	raw, err := json.Marshal(user.Details)
	if err != nil {
		return err
	}
	if len(raw) > memberInlineFieldBytes {
		digest := sha256.Sum256(raw)
		user.Digest = hex.EncodeToString(digest[:])
		user.Attachments, user.References, user.Context = len(message.Attachments), len(message.References), len(message.Context)
		user.Details = ReadingUserDetails{}
	}
	return head.store(journal, item)
}

func readIndexedUser(journal *member.Journal, node *ReadingPageNode, head readingTextHead, details bool) error {
	user := head.User
	if user == nil || head.Depth < 1 || head.Bytes < 0 || user.Body == nil && (len(user.Text) != head.Bytes || !utf8.ValidString(user.Text)) || user.Body != nil && (len(user.Text) != 0 || user.Body.End != int64(head.Bytes)) {
		return ErrAuthorityCorrupt
	}
	value := &ReadingText{Bytes: head.Bytes, Text: user.Text, DetailsHash: user.Digest, Attachments: user.Attachments, References: user.References, Context: user.Context, User: user.Details}
	node.Text, node.Depth = value, head.Depth
	if details && user.Digest != "" {
		event, err := journal.Entry(node.ID)
		if err != nil || event.Kind != string(EntryUserMessage) || event.Depth != head.Depth || event.Turn != node.Turn || event.Run != node.Run {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		data, err := readMemberEntryData(journal, event)
		if err != nil {
			return err
		}
		value.User = userDetails(data.Facts.Message)
	}
	return nil
}
