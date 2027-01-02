package db

import (
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
)

type googleParticipantIdentity struct {
	Number string `json:"number"`
	ID     string `json:"id"`
	IsMe   bool   `json:"is_me"`
}

func hasNewNonSelfGoogleReactionTx(tx *sql.Tx, conversationID, beforeJSON, afterJSON string) (bool, error) {
	afterTrimmed := strings.TrimSpace(afterJSON)
	if afterTrimmed == "" || afterTrimmed == "null" || afterTrimmed == strings.TrimSpace(beforeJSON) {
		return false, nil
	}

	var afterReactions []tapbackReaction
	if err := json.Unmarshal([]byte(afterTrimmed), &afterReactions); err != nil || len(afterReactions) == 0 {
		return false, nil
	}

	beforeActorsByEmoji := make(map[string]map[string]bool)
	if beforeTrimmed := strings.TrimSpace(beforeJSON); beforeTrimmed != "" && beforeTrimmed != "null" {
		var beforeReactions []tapbackReaction
		if err := json.Unmarshal([]byte(beforeTrimmed), &beforeReactions); err == nil {
			for _, r := range beforeReactions {
				emoji := strings.TrimSpace(r.Emoji)
				if emoji == "" || r.Count <= 0 {
					continue
				}
				set := beforeActorsByEmoji[emoji]
				if set == nil {
					set = make(map[string]bool, len(r.Actors))
					beforeActorsByEmoji[emoji] = set
				}
				for _, actor := range r.Actors {
					if a := strings.TrimSpace(actor); a != "" {
						set[a] = true
					}
				}
			}
		}
	}

	selfIDs, selfPhones, err := loadGoogleSelfActorsTx(tx, conversationID)
	if err != nil {
		return false, err
	}

	for _, r := range afterReactions {
		emoji := strings.TrimSpace(r.Emoji)
		if emoji == "" || r.Count <= 0 {
			continue
		}
		prevActors := beforeActorsByEmoji[emoji]
		for _, rawActor := range r.Actors {
			actor := strings.TrimSpace(rawActor)
			if actor == "" || isSelfGoogleActor(actor, selfIDs, selfPhones) {
				continue
			}
			if !prevActors[actor] {
				return true, nil
			}
		}
	}
	return false, nil
}

func loadGoogleSelfActorsTx(tx *sql.Tx, conversationID string) (map[string]bool, map[string]bool, error) {
	selfIDs := make(map[string]bool)
	selfPhones := make(map[string]bool)
	if strings.TrimSpace(conversationID) == "" {
		return selfIDs, selfPhones, nil
	}
	var participantsJSON string
	err := tx.QueryRow(`SELECT participants FROM conversations WHERE conversation_id = ?`, conversationID).Scan(&participantsJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return selfIDs, selfPhones, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var participants []googleParticipantIdentity
	if err := json.Unmarshal([]byte(participantsJSON), &participants); err != nil {
		return selfIDs, selfPhones, nil
	}
	for _, p := range participants {
		if !p.IsMe {
			continue
		}
		if id := strings.TrimSpace(p.ID); id != "" {
			selfIDs[id] = true
		}
		if num := strings.TrimSpace(p.Number); num != "" {
			selfIDs[num] = true
			if digits := reactionPhoneDigits(num); digits != "" {
				selfPhones[digits] = true
			}
		}
	}
	return selfIDs, selfPhones, nil
}

func isSelfGoogleActor(actor string, selfIDs, selfPhones map[string]bool) bool {
	if strings.EqualFold(actor, "me") || selfIDs[actor] {
		return true
	}
	if digits := reactionPhoneDigits(actor); digits != "" && selfPhones[digits] {
		return true
	}
	return false
}

func reactionPhoneDigits(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.Contains(raw, "@") {
		return ""
	}
	var b strings.Builder
	for _, r := range raw {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
			continue
		}
		switch r {
		case '+', ' ', '(', ')', '.', '-':
		default:
			return ""
		}
	}
	digits := b.String()
	if len(digits) < 7 {
		return ""
	}
	return digits
}

// markConversationReactionUnreadTx ensures unread_count >= 1 after a live
// non-self reaction on a message in conversationID, and arms the trailing
// snapshot guard so a Google Conversation snapshot at the reaction timestamp
// does not clobber unread_count back to 0 before the phone clears unread.
func markConversationReactionUnreadTx(tx *sql.Tx, conversationID string, targetMsgTS, reactionEventTS int64) error {
	if strings.TrimSpace(conversationID) == "" {
		return nil
	}
	var existingUnread, existingPending int
	var existingLastTS, existingReactionTS, existingTargetTS int64
	err := tx.QueryRow(`
		SELECT unread_count, last_message_ts, reaction_unread_pending, reaction_unread_ts, reaction_target_ts
		FROM conversations
		WHERE conversation_id = ?
	`, conversationID).Scan(&existingUnread, &existingLastTS, &existingPending, &existingReactionTS, &existingTargetTS)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}

	nextUnread := existingUnread
	if nextUnread < 1 {
		nextUnread = 1
	}
	nextLastTS := existingLastTS
	if reactionEventTS > nextLastTS {
		nextLastTS = reactionEventTS
	}
	nextTargetTS := existingTargetTS
	if targetMsgTS > nextTargetTS {
		nextTargetTS = targetMsgTS
	}
	nextPending := existingPending
	if existingUnread == 0 || existingReactionTS > 0 {
		nextPending = 1
	} else if existingPending == 0 && reactionEventTS == 0 {
		nextPending = 2
	}
	nextReactionTS := existingReactionTS
	if reactionEventTS > 0 {
		if nextLastTS > nextReactionTS {
			nextReactionTS = nextLastTS
		}
	} else if existingLastTS > targetMsgTS {
		var hasMsgAtOrAfter int
		err := tx.QueryRow(`
			SELECT 1 FROM messages
			WHERE conversation_id = ? AND timestamp_ms >= ?
			LIMIT 1
		`, conversationID, existingLastTS).Scan(&hasMsgAtOrAfter)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if errors.Is(err, sql.ErrNoRows) && existingLastTS > nextReactionTS {
			nextReactionTS = existingLastTS
		}
	}

	_, err = tx.Exec(`
		UPDATE conversations
		SET unread_count = ?,
		    last_message_ts = ?,
		    reaction_unread_pending = ?,
		    reaction_unread_ts = ?,
		    reaction_target_ts = ?
		WHERE conversation_id = ?
	`, nextUnread, nextLastTS, nextPending, nextReactionTS, nextTargetTS, conversationID)
	return err
}
