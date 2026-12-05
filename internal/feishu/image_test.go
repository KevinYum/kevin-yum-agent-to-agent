package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestImageAndPostMessageIngestionDownloadsMedia(t *testing.T) {
	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 0}
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "GET" && strings.Contains(request.URL.Path, "/resources/") && request.URL.Query().Get("type") == "image" {
			writer.Header().Set("Content-Type", "image/png")
			_, _ = writer.Write(pngBytes)
			return
		}
		fmt.Fprint(writer, `{"code":0,"data":{}}`)
	})
	adapter.MediaDir = t.TempDir()

	// 1. Standalone image message
	if err := adapter.Receive(context.Background(), "m-img-1", "chat", adapter.Owner, "image", `{"image_key":"img_v3_abc"}`, "1000"); err != nil {
		t.Fatal(err)
	}
	// 2. Rich-text post with text + inline image
	postJSON := `{"zh_cn":{"title":"报错截图","content":[[{"tag":"text","text":"点刷新弹出这个"},{"tag":"img","image_key":"img_v3_def"}]]}}`
	if err := adapter.Receive(context.Background(), "m-post-1", "chat", adapter.Owner, "post", postJSON, "2000"); err != nil {
		t.Fatal(err)
	}
	// 3. Text-only post (immediately prepared, no download needed)
	if err := adapter.Receive(context.Background(), "m-post-text", "chat", adapter.Owner, "post", `{"title":"","content":[[{"tag":"text","text":"纯富文本"}]]}`, "3000"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { adapter.images(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(3 * time.Second)
	for {
		var pending int
		if err := adapter.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM inbox_events WHERE prepared=0").Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	checkBody := func(id string, wants ...string) string {
		var body string
		var prepared int
		if err := adapter.Store.ReadDB.QueryRow("SELECT body, prepared FROM inbox_events WHERE message_id=?", id).Scan(&body, &prepared); err != nil {
			t.Fatal(id, err)
		}
		if prepared != 1 {
			t.Fatalf("%s not prepared", id)
		}
		for _, want := range wants {
			if !strings.Contains(body, want) {
				t.Fatalf("%s missing %q in %q", id, want, body)
			}
		}
		return body
	}

	imgBody := checkBody("m-img-1", "read_file", ".png")
	postBody := checkBody("m-post-1", "报错截图", "点刷新弹出这个", "read_file", ".png")
	checkBody("m-post-text", "纯富文本")

	// Verify downloaded files exist on disk with exact PNG bytes.
	for _, body := range []string{imgBody, postBody} {
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, "- ") {
				path := strings.TrimPrefix(line, "- ")
				data, err := os.ReadFile(path)
				if err != nil || string(data) != string(pngBytes) {
					t.Fatalf("downloaded image mismatch at %s: %v", path, err)
				}
			}
		}
	}
}

func TestImageDownloadFailureAlertsCleanly(t *testing.T) {
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(writer, `{"code":500,"msg":"boom"}`)
	})
	adapter.MediaDir = t.TempDir()
	if err := adapter.Receive(context.Background(), "m-img-fail", "chat", adapter.Owner, "image", `{"image_key":"img_bad"}`, "1000"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { adapter.images(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(3 * time.Second)
	for {
		var state string
		if err := adapter.Store.ReadDB.QueryRow("SELECT state FROM inbox_events WHERE message_id='m-img-fail'").Scan(&state); err != nil {
			t.Fatal(err)
		}
		if state == "superseded" || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	var payload string
	if err := adapter.Store.ReadDB.QueryRow("SELECT payload_json FROM outbox WHERE kind='alert' AND turn_id='m-img-fail'").Scan(&payload); err != nil {
		t.Fatal("missing alert on failed image download", err)
	}
	var detail map[string]string
	_ = json.Unmarshal([]byte(payload), &detail)
	if detail["tag"] != "ROLE_ERROR" {
		t.Fatal(detail)
	}
}
