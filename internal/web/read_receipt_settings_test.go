package web

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/maxghenis/openmessage/internal/bridge"
	"github.com/maxghenis/openmessage/internal/db"
	"github.com/maxghenis/openmessage/internal/storage/dataversion"
)

func TestReadReceiptSettingsStorePersistenceAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenReadReceiptSettingsStore(dir)
	if err != nil {
		t.Fatalf("OpenReadReceiptSettingsStore: %v", err)
	}

	snap := store.Snapshot()
	if snap.GlobalDefault {
		t.Fatalf("default GlobalDefault = true, want false")
	}
	if len(snap.Overrides) != 0 {
		t.Fatalf("default Overrides = %v, want empty", snap.Overrides)
	}
	if store.EnabledForConversation("conv-a") {
		t.Fatalf("EnabledForConversation(conv-a) = true, want false")
	}

	if _, err := store.SetConversationOverride("conv-a", ReadReceiptOverrideOn); err != nil {
		t.Fatalf("SetConversationOverride(on): %v", err)
	}
	if !store.EnabledForConversation("conv-a") {
		t.Fatalf("EnabledForConversation(conv-a) = false, want true")
	}
	if store.EnabledForConversation("conv-b") {
		t.Fatalf("EnabledForConversation(conv-b) = true, want false")
	}

	if _, err := store.SetGlobalDefault(true); err != nil {
		t.Fatalf("SetGlobalDefault(true): %v", err)
	}
	if !store.EnabledForConversation("conv-b") {
		t.Fatalf("EnabledForConversation(conv-b) = false, want true after global enable")
	}

	if _, err := store.SetConversationOverride("conv-b", ReadReceiptOverrideOff); err != nil {
		t.Fatalf("SetConversationOverride(off): %v", err)
	}
	if store.EnabledForConversation("conv-b") {
		t.Fatalf("EnabledForConversation(conv-b) = true, want false with off override")
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenReadReceiptSettingsStore(dir)
	if err != nil {
		t.Fatalf("reopen OpenReadReceiptSettingsStore: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if !reopened.EnabledForConversation("conv-a") {
		t.Fatalf("reopened EnabledForConversation(conv-a) = false, want true")
	}
	if reopened.EnabledForConversation("conv-b") {
		t.Fatalf("reopened EnabledForConversation(conv-b) = true, want false")
	}
	if !reopened.EnabledForConversation("conv-c") {
		t.Fatalf("reopened EnabledForConversation(conv-c) = false, want true")
	}

	if _, err := reopened.SetConversationOverride("conv-b", ReadReceiptOverrideDefault); err != nil {
		t.Fatalf("SetConversationOverride(default): %v", err)
	}
	if !reopened.EnabledForConversation("conv-b") {
		t.Fatalf("EnabledForConversation(conv-b) = false after reset to default, want true")
	}
	if _, exists := reopened.Snapshot().Overrides["conv-b"]; exists {
		t.Fatalf("expected conv-b override row deleted after reset to default")
	}
}

func TestReadReceiptSettingsStoreFailClosedOnWriteError(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenReadReceiptSettingsStore(dir)
	if err != nil {
		t.Fatalf("OpenReadReceiptSettingsStore: %v", err)
	}
	if _, err := store.SetGlobalDefault(true); err != nil {
		t.Fatalf("SetGlobalDefault(true): %v", err)
	}
	if _, err := store.SetConversationOverride("conv-on", ReadReceiptOverrideOn); err != nil {
		t.Fatalf("SetConversationOverride(on): %v", err)
	}

	// Close underlying DB to force persistence failures.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, err := store.SetGlobalDefault(false); err == nil {
		t.Fatalf("expected error from SetGlobalDefault(false) on closed db")
	}
	if store.EnabledForConversation("conv-default") {
		t.Fatalf("expected global fail-closed latch to disable conv-default")
	}

	if _, err := store.SetConversationOverride("conv-on", ReadReceiptOverrideOff); err == nil {
		t.Fatalf("expected error from SetConversationOverride(off) on closed db")
	}
	if store.EnabledForConversation("conv-on") {
		t.Fatalf("expected per-conversation fail-closed latch to disable conv-on")
	}
}

func TestReadReceiptSettingsAPIAndServerEnforcement(t *testing.T) {
	dir := t.TempDir()
	legacyDBPath := filepath.Join(dir, "messages.db")
	msgStore, err := db.New(legacyDBPath)
	if err != nil {
		t.Fatalf("db.New: %v", err)
	}
	defer func() { _ = msgStore.Close() }()

	if err := msgStore.UpsertConversation(&db.Conversation{
		ConversationID: "wa-conv",
		SourcePlatform: "whatsapp",
		Name:           "WA Chat",
	}); err != nil {
		t.Fatalf("UpsertConversation: %v", err)
	}
	if err := msgStore.UpsertConversation(&db.Conversation{
		ConversationID: "c",
		SourcePlatform: "sms",
		Name:           "SMS Chat",
	}); err != nil {
		t.Fatalf("UpsertConversation sms: %v", err)
	}

	probe := dataversion.New(legacyDBPath)
	defer func() { _ = probe.Close() }()
	revBefore, err := probe.Read(context.Background())
	if err != nil {
		t.Fatalf("probe.Read before: %v", err)
	}

	settings, err := OpenReadReceiptSettingsStore(dir)
	if err != nil {
		t.Fatalf("OpenReadReceiptSettingsStore: %v", err)
	}
	defer func() { _ = settings.Close() }()

	events := NewEventBroker()
	subID, subCh := events.Subscribe()
	defer events.Unsubscribe(subID)

	tracker := NewReadReceiptTracker()
	var waClient = struct{ id string }{id: "wa-1"}
	tracker.Add(bridge.ReadReceiptCandidate{
		Platform:             "whatsapp",
		RemoteConversationID: "wa-conv",
		RemoteMessageID:      "m1",
		SenderID:             "15550001111@s.whatsapp.net",
		TimestampMS:          1000,
		Client:               &waClient,
	})

	googleReceipts := NewGoogleReadReceipts()
	googlePhone := &googleReceiptPhone{list: googleMessages("10", "11")}
	googlePhone.report(googleReceipts, 0, false)
	googlePhone.report(googleReceipts, 1, true)

	sentCalls := 0
	handler := APIHandlerWithOptions(msgStore, nil, zerolog.Nop(), nil, APIOptions{
		Events:              events,
		ReadReceiptSettings: settings,
		ReadReceiptTracker:  tracker,
		GoogleReadReceipts:  googleReceipts,
		GooglePhone:         googlePhone,
		SendWhatsAppReadReceipt: func(_ context.Context, _ any, _ string, _ []string, _ string, _ time.Time) error {
			sentCalls++
			return nil
		},
	})

	// /api/status includes default read_receipts.
	statusRec := httptest.NewRecorder()
	handler.ServeHTTP(statusRec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1/api/status", nil))
	if statusRec.Code != http.StatusOK {
		t.Fatalf("/api/status code = %d, want 200", statusRec.Code)
	}
	var statusPayload struct {
		ReadReceipts ReadReceiptSettingsSnapshot `json:"read_receipts"`
	}
	if err := json.Unmarshal(statusRec.Body.Bytes(), &statusPayload); err != nil {
		t.Fatalf("decode /api/status: %v", err)
	}
	if statusPayload.ReadReceipts.GlobalDefault {
		t.Fatalf("/api/status read_receipts.global_default = true, want false")
	}

	// Default off: /api/read-receipts skips without calling sender or consuming tracker entry.
	rrBody := `{"conversation_id":"wa-conv","messages":[{"message_id":"msg-1","source_id":"m1","timestamp_ms":1000}]}`
	rrRec := httptest.NewRecorder()
	handler.ServeHTTP(rrRec, httptest.NewRequest(http.MethodPost, "http://127.0.0.1/api/read-receipts", bytes.NewBufferString(rrBody)))
	if rrRec.Code != http.StatusOK {
		t.Fatalf("/api/read-receipts (disabled) code = %d, want 200", rrRec.Code)
	}
	if sentCalls != 0 {
		t.Fatalf("sentCalls = %d, want 0 while disabled", sentCalls)
	}
	var rrResp map[string]any
	if err := json.Unmarshal(rrRec.Body.Bytes(), &rrResp); err != nil {
		t.Fatalf("decode /api/read-receipts: %v", err)
	}
	if rrResp["disabled"] != true {
		t.Fatalf("expected disabled=true in response, got %v", rrResp)
	}

	// Bad POST /api/settings rejected.
	badRec := httptest.NewRecorder()
	handler.ServeHTTP(badRec, httptest.NewRequest(http.MethodPost, "http://127.0.0.1/api/settings", bytes.NewBufferString(`{"conversation_id":"wa-conv","mode":"invalid"}`)))
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("bad /api/settings code = %d, want 400", badRec.Code)
	}

	// Per-conversation override "on" broadcasts SSE settings event and allows dispatch.
	setRec := httptest.NewRecorder()
	handler.ServeHTTP(setRec, httptest.NewRequest(http.MethodPost, "http://127.0.0.1/api/settings", bytes.NewBufferString(`{"conversation_id":"wa-conv","mode":"on"}`)))
	if setRec.Code != http.StatusOK {
		t.Fatalf("POST /api/settings code = %d, want 200: %s", setRec.Code, setRec.Body.String())
	}
	select {
	case evt := <-subCh:
		if evt.Type != EventTypeSettings {
			t.Fatalf("SSE event type = %q, want %q", evt.Type, EventTypeSettings)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for SSE settings event")
	}

	// Sidecar writes must NOT bump messages.db PRAGMA data_version.
	revAfter, err := probe.Read(context.Background())
	if err != nil {
		t.Fatalf("probe.Read after: %v", err)
	}
	if revAfter != revBefore {
		t.Fatalf("messages.db data_version changed from %d to %d after settings write", revBefore, revAfter)
	}

	// Dispatch now succeeds because wa-conv override is "on".
	rrRec2 := httptest.NewRecorder()
	handler.ServeHTTP(rrRec2, httptest.NewRequest(http.MethodPost, "http://127.0.0.1/api/read-receipts", bytes.NewBufferString(rrBody)))
	if rrRec2.Code != http.StatusOK {
		t.Fatalf("/api/read-receipts (override on) code = %d, want 200", rrRec2.Code)
	}
	if sentCalls != 1 {
		t.Fatalf("sentCalls = %d, want 1 after override on", sentCalls)
	}

	// Google/SMS conversation is skipped while global_default is false.
	smsBody := `{"conversation_id":"c","messages":[{"message_id":"sms-11","source_id":"11","timestamp_ms":2}]}`
	smsRec := httptest.NewRecorder()
	handler.ServeHTTP(smsRec, httptest.NewRequest(http.MethodPost, "http://127.0.0.1/api/read-receipts", bytes.NewBufferString(smsBody)))
	if smsRec.Code != http.StatusOK {
		t.Fatalf("/api/read-receipts sms (disabled) code = %d, want 200", smsRec.Code)
	}
	if len(googlePhone.marks) != 0 {
		t.Fatalf("googlePhone.marks = %v, want empty while disabled", googlePhone.marks)
	}

	// Enable SMS conversation via per-chat override and verify GET /api/settings + dispatch.
	setSMSRec := httptest.NewRecorder()
	handler.ServeHTTP(setSMSRec, httptest.NewRequest(http.MethodPost, "http://127.0.0.1/api/settings", bytes.NewBufferString(`{"conversation_id":"c","mode":"on"}`)))
	if setSMSRec.Code != http.StatusOK {
		t.Fatalf("POST /api/settings sms code = %d, want 200: %s", setSMSRec.Code, setSMSRec.Body.String())
	}
	getRec := httptest.NewRecorder()
	handler.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1/api/settings", nil))
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET /api/settings code = %d, want 200", getRec.Code)
	}
	var gotSettings struct {
		ReadReceipts ReadReceiptSettingsSnapshot `json:"read_receipts"`
	}
	if err := json.Unmarshal(getRec.Body.Bytes(), &gotSettings); err != nil {
		t.Fatalf("decode GET /api/settings: %v", err)
	}
	if gotSettings.ReadReceipts.Overrides["c"] != ReadReceiptOverrideOn || gotSettings.ReadReceipts.Overrides["wa-conv"] != ReadReceiptOverrideOn {
		t.Fatalf("GET /api/settings overrides = %v, want c=on and wa-conv=on", gotSettings.ReadReceipts.Overrides)
	}

	smsRec2 := httptest.NewRecorder()
	handler.ServeHTTP(smsRec2, httptest.NewRequest(http.MethodPost, "http://127.0.0.1/api/read-receipts", bytes.NewBufferString(smsBody)))
	if smsRec2.Code != http.StatusOK {
		t.Fatalf("/api/read-receipts sms (override on) code = %d, want 200", smsRec2.Code)
	}
	if len(googlePhone.marks) != 1 || googlePhone.marks[0] != "11" {
		t.Fatalf("googlePhone.marks = %v, want [11]", googlePhone.marks)
	}
}

func TestReadReceiptSettingsConcurrentWriteOrder(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenReadReceiptSettingsStore(dir)
	if err != nil {
		t.Fatalf("OpenReadReceiptSettingsStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 25 {
				_, _ = store.SetGlobalDefault((id+i)%2 == 0)
				_, _ = store.SetConversationOverride("conv-race", []string{ReadReceiptOverrideDefault, ReadReceiptOverrideOn, ReadReceiptOverrideOff}[(id+i)%3])
			}
		}(g)
	}
	wg.Wait()

	memSnap := store.Snapshot()
	reopened, err := OpenReadReceiptSettingsStore(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	diskSnap := reopened.Snapshot()
	if memSnap.GlobalDefault != diskSnap.GlobalDefault {
		t.Fatalf("in-memory global_default=%v diverged from sqlite=%v", memSnap.GlobalDefault, diskSnap.GlobalDefault)
	}
	if memSnap.Overrides["conv-race"] != diskSnap.Overrides["conv-race"] {
		t.Fatalf("in-memory override=%q diverged from sqlite=%q", memSnap.Overrides["conv-race"], diskSnap.Overrides["conv-race"])
	}
}
