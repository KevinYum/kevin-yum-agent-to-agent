package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func fakePublisher(t *testing.T, body string) (*ArtifactPublisher, string, string) {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "report.md")
	if err := os.WriteFile(source, []byte("# Report"), 0600); err != nil {
		t.Fatal(err)
	}
	executable := filepath.Join(root, "lark-cli")
	calls := filepath.Join(root, "calls")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + calls + "'\n" + body
	if err := os.WriteFile(executable, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	cache := `{"folder_token":"root-folder","dates":{"2026-12-04":"day-folder"}}`
	if err := os.WriteFile(filepath.Join(root, ".artifact-folders.json"), []byte(cache), 0600); err != nil {
		t.Fatal(err)
	}
	return &ArtifactPublisher{Root: root, Executable: executable}, source, calls
}

func TestPendingTicketSurvivesPublisherRestartWithoutReupload(t *testing.T) {
	publisher, source, calls := fakePublisher(t, `
case "$2" in
  +import) printf '%s\n' '{"ok":true,"data":{"ready":false,"ticket":"ticket_1"}}' ;;
  +task_result) printf '%s\n' '{"ok":true,"data":{"ready":true,"result":{"token":"doc-token","url":"https://www.feishu.cn/docx/doc-token"}}}' ;;
  *) exit 2 ;;
esac
`)
	day := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	result, err := publisher.Publish(context.Background(), source, "", day)
	if !errors.Is(err, ErrPending) || result.Ticket != "ticket_1" {
		t.Fatal(result, err)
	}
	reopened := &ArtifactPublisher{Root: publisher.Root, Executable: publisher.Executable}
	result, err = reopened.Publish(context.Background(), source, "", day.Add(24*time.Hour))
	if err != nil || result.Type != "docx" || result.URL == "" || result.FolderToken != "day-folder" {
		t.Fatal(result, err)
	}
	if _, err := reopened.Publish(context.Background(), source, "", day); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(calls)
	text := string(data)
	if strings.Count(text, "+import") != 1 || strings.Count(text, "+task_result --scenario import --ticket ticket_1") != 1 ||
		strings.Count(text, "--as user") != 2 || !strings.Contains(text, "--file ./report.md") || !strings.Contains(text, "--type docx") {
		t.Fatal(text)
	}
}

func TestTicketInFailureResumesAndUnknownUploadNeverRepeats(t *testing.T) {
	publisher, source, calls := fakePublisher(t, `
case "$2" in
 +import) printf '%s\n' '{"ok":false,"error":{"message":"rate limit","hint":"lark-cli drive +task_result --scenario import --ticket ticket_2"}}' >&2; exit 1 ;;
 +task_result) printf '%s\n' '{"ok":true,"data":{"token":"recovered"}}' ;;
esac
`)
	day := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	if result, err := publisher.Publish(context.Background(), source, "", day); err == nil || result.Ticket != "ticket_2" {
		t.Fatal(result, err)
	}
	if _, err := publisher.Publish(context.Background(), source, "", day); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(calls)
	if strings.Count(string(data), "+import") != 1 {
		t.Fatal(string(data))
	}
	unknown, other, log := fakePublisher(t, "exit 1\n")
	if _, err := unknown.Publish(context.Background(), other, "", day); err == nil {
		t.Fatal("failure reported success")
	}
	if _, err := unknown.Publish(context.Background(), other, "", day); err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Fatal(err)
	}
	data, _ = os.ReadFile(log)
	if strings.Count(string(data), "+import") != 1 {
		t.Fatal("unconfirmed upload was repeated", string(data))
	}
}

func TestFolderCachePaginationAndNonMarkdown(t *testing.T) {
	publisher, source, calls := fakePublisher(t, `
case "$2 $3" in
 "files list")
   case "$*" in
     *next-page*) printf '%s\n' '{"ok":true,"data":{"files":[{"type":"folder","name":"A2A 产物","token":"root"}]}}' ;;
     *root*) printf '%s\n' '{"ok":true,"data":{"files":[],"has_more":false}}' ;;
     *) printf '%s\n' '{"ok":true,"data":{"files":[],"has_more":true,"next_page_token":"next-page"}}' ;;
   esac ;;
 "+create-folder --name") printf '%s\n' '{"ok":true,"data":{"folder_token":"day"}}' ;;
 "+upload --file") printf '%s\n' '{"ok":true,"data":{"file_token":"file-token"}}' ;;
 *) exit 2 ;;
esac
`)
	os.Remove(filepath.Join(publisher.Root, ".artifact-folders.json"))
	target := strings.TrimSuffix(source, ".md") + ".pdf"
	if err := os.Rename(source, target); err != nil {
		t.Fatal(err)
	}
	result, err := publisher.Publish(context.Background(), target, "", time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC))
	if err != nil || result.Type != "file" || result.URL != "https://www.feishu.cn/file/file-token" {
		t.Fatal(result, err)
	}
	data, _ := os.ReadFile(calls)
	if strings.Contains(string(data), "+import") || strings.Contains(string(data), "files list --folder-token") {
		t.Fatal(string(data))
	}
}
