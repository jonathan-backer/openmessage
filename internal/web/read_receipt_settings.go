package web

import (
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"

	_ "modernc.org/sqlite"
)

const (
	readReceiptSettingsDBName   = "read_receipts.sqlite3"
	readReceiptSettingGlobalKey = "global_default"
	ReadReceiptOverrideDefault  = "default"
	ReadReceiptOverrideOn       = "on"
	ReadReceiptOverrideOff      = "off"
)

// ReadReceiptSettingsSnapshot is the serializable view of the backend-persisted
// read-receipt preferences returned by /api/status and /api/settings.
type ReadReceiptSettingsSnapshot struct {
	GlobalDefault bool              `json:"global_default"`
	Overrides     map[string]string `json:"overrides"`
}

// ReadReceiptSettingsStore persists the global default and per-conversation
// read-receipt overrides in a dedicated sidecar SQLite database inside DataDir.
// Keeping it separate from messages.db and the v2 store ensures settings writes
// never bump PRAGMA data_version on the stores watched by dataversion.Probe.
type ReadReceiptSettingsStore struct {
	db      *sql.DB
	writeMu sync.Mutex

	mu                   sync.RWMutex
	globalDefault        bool
	globalFailClosed     bool
	overrides            map[string]string
	convPausedFailClosed map[string]bool
}

// OpenReadReceiptSettingsStore opens (creating if needed) read_receipts.sqlite3
// under dataDir and loads persisted settings into memory.
func OpenReadReceiptSettingsStore(dataDir string) (*ReadReceiptSettingsStore, error) {
	dataDir = strings.TrimSpace(dataDir)
	if dataDir == "" {
		return nil, errors.New("read receipt settings data directory is required")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create read receipt settings directory: %w", err)
	}
	dbPath := filepath.Join(dataDir, readReceiptSettingsDBName)
	conn, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)")
	if err != nil {
		return nil, fmt.Errorf("open read receipt settings db: %w", err)
	}
	conn.SetMaxOpenConns(1)

	if err := initReadReceiptSettingsSchema(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}

	s := &ReadReceiptSettingsStore{
		db:                   conn,
		overrides:            make(map[string]string),
		convPausedFailClosed: make(map[string]bool),
	}
	if err := s.load(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return s, nil
}

func initReadReceiptSettingsSchema(conn *sql.DB) error {
	const schema = `
CREATE TABLE IF NOT EXISTS read_receipt_settings (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS read_receipt_overrides (
	conversation_id TEXT PRIMARY KEY,
	mode            TEXT NOT NULL CHECK (mode IN ('on', 'off'))
);
`
	if _, err := conn.Exec(schema); err != nil {
		return fmt.Errorf("init read receipt settings schema: %w", err)
	}
	return nil
}

func (s *ReadReceiptSettingsStore) load() error {
	var rawGlobal string
	err := s.db.QueryRow(
		`SELECT value FROM read_receipt_settings WHERE key = ?`,
		readReceiptSettingGlobalKey,
	).Scan(&rawGlobal)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("load global read receipt setting: %w", err)
	}
	globalDefault := strings.EqualFold(strings.TrimSpace(rawGlobal), "true")

	rows, err := s.db.Query(`SELECT conversation_id, mode FROM read_receipt_overrides`)
	if err != nil {
		return fmt.Errorf("load read receipt overrides: %w", err)
	}
	defer rows.Close()

	overrides := make(map[string]string)
	for rows.Next() {
		var convID, mode string
		if err := rows.Scan(&convID, &mode); err != nil {
			return fmt.Errorf("scan read receipt override: %w", err)
		}
		convID = strings.TrimSpace(convID)
		mode = strings.ToLower(strings.TrimSpace(mode))
		if convID != "" && (mode == ReadReceiptOverrideOn || mode == ReadReceiptOverrideOff) {
			overrides[convID] = mode
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate read receipt overrides: %w", err)
	}

	s.mu.Lock()
	s.globalDefault = globalDefault
	s.overrides = overrides
	s.mu.Unlock()
	return nil
}

// Close closes the underlying sidecar SQLite database.
func (s *ReadReceiptSettingsStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// Snapshot returns a copy of the current settings state.
func (s *ReadReceiptSettingsStore) Snapshot() ReadReceiptSettingsSnapshot {
	if s == nil {
		return ReadReceiptSettingsSnapshot{Overrides: map[string]string{}}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	overrides := make(map[string]string, len(s.overrides))
	maps.Copy(overrides, s.overrides)
	global := s.globalDefault && !s.globalFailClosed
	return ReadReceiptSettingsSnapshot{
		GlobalDefault: global,
		Overrides:     overrides,
	}
}

// EnabledForConversation returns whether outbound read receipts are permitted
// for conversationID, evaluating override ?? global_default with fail-closed
// opt-out latches applied.
func (s *ReadReceiptSettingsStore) EnabledForConversation(conversationID string) bool {
	if s == nil {
		return true
	}
	convID := strings.TrimSpace(conversationID)
	s.mu.RLock()
	defer s.mu.RUnlock()

	if convID != "" {
		if s.convPausedFailClosed[convID] {
			return false
		}
		if mode, ok := s.overrides[convID]; ok {
			return mode == ReadReceiptOverrideOn
		}
	}
	if s.globalFailClosed {
		return false
	}
	return s.globalDefault
}

// SetGlobalDefault persists the global default read-receipt setting. If saving
// false fails, it latches globalFailClosed so receipts stop in memory.
func (s *ReadReceiptSettingsStore) SetGlobalDefault(enabled bool) (ReadReceiptSettingsSnapshot, error) {
	if s == nil {
		return ReadReceiptSettingsSnapshot{Overrides: map[string]string{}}, errors.New("read receipt settings store unavailable")
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	val := "false"
	if enabled {
		val = "true"
	}
	_, err := s.db.Exec(
		`INSERT INTO read_receipt_settings (key, value) VALUES (?, ?)
		 ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		readReceiptSettingGlobalKey,
		val,
	)
	if err != nil {
		if !enabled {
			s.mu.Lock()
			s.globalFailClosed = true
			s.mu.Unlock()
		}
		return s.Snapshot(), fmt.Errorf("persist global read receipt setting: %w", err)
	}
	s.mu.Lock()
	s.globalDefault = enabled
	s.globalFailClosed = false
	s.mu.Unlock()
	return s.Snapshot(), nil
}

// SetConversationOverride persists a per-conversation override ("default",
// "on", or "off"). Setting "default" deletes the override row. If saving an
// opt-out ("off", or "default" while the global default is false) fails, it
// latches convPausedFailClosed[conversationID] so receipts stop in memory.
func (s *ReadReceiptSettingsStore) SetConversationOverride(conversationID, mode string) (ReadReceiptSettingsSnapshot, error) {
	if s == nil {
		return ReadReceiptSettingsSnapshot{Overrides: map[string]string{}}, errors.New("read receipt settings store unavailable")
	}
	convID := strings.TrimSpace(conversationID)
	if convID == "" {
		return s.Snapshot(), errors.New("conversation_id is required")
	}
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode != ReadReceiptOverrideDefault && mode != ReadReceiptOverrideOn && mode != ReadReceiptOverrideOff {
		return s.Snapshot(), fmt.Errorf("invalid read receipt override mode %q", mode)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var err error
	if mode == ReadReceiptOverrideDefault {
		_, err = s.db.Exec(`DELETE FROM read_receipt_overrides WHERE conversation_id = ?`, convID)
	} else {
		_, err = s.db.Exec(
			`INSERT INTO read_receipt_overrides (conversation_id, mode) VALUES (?, ?)
			 ON CONFLICT(conversation_id) DO UPDATE SET mode = excluded.mode`,
			convID,
			mode,
		)
	}
	if err != nil {
		s.mu.Lock()
		if mode == ReadReceiptOverrideOff || (mode == ReadReceiptOverrideDefault && (!s.globalDefault || s.globalFailClosed)) {
			s.convPausedFailClosed[convID] = true
		}
		s.mu.Unlock()
		return s.Snapshot(), fmt.Errorf("persist read receipt override: %w", err)
	}

	s.mu.Lock()
	if mode == ReadReceiptOverrideDefault {
		delete(s.overrides, convID)
	} else {
		s.overrides[convID] = mode
	}
	delete(s.convPausedFailClosed, convID)
	s.mu.Unlock()
	return s.Snapshot(), nil
}
