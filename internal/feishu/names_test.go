package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func TestChatNameCachePersistsAndSurvivesFetchFailure(t *testing.T) {
	var failed atomic.Bool
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if failed.Load() {
			fmt.Fprint(writer, `{"code":99991400,"msg":"unavailable"}`)
			return
		}
		fmt.Fprint(writer, `{"code":0,"data":{"name":"飞书真实群名"}}`)
	})
	ctx := context.Background()
	if err := adapter.RefreshChatName(ctx, "room", "chat"); err != nil {
		t.Fatal(err)
	}
	if name, err := adapter.Store.Meta(ctx, "chat_name:room"); err != nil || name != "飞书真实群名" {
		t.Fatal(name, err)
	}
	failed.Store(true)
	if err := adapter.RefreshChatName(ctx, "room", "chat"); err == nil {
		t.Fatal("failure hidden")
	}
	if name, _ := adapter.Store.Meta(ctx, "chat_name:room"); name != "飞书真实群名" {
		t.Fatal("cache lost", name)
	}
	var event larkim.P2ChatUpdatedV1
	if err := json.Unmarshal([]byte(`{"event":{"chat_id":"chat","after_change":{"name":"群改名后"}}}`), &event); err != nil {
		t.Fatal(err)
	}
	if err := adapter.HandleChatUpdated(ctx, &event); err != nil {
		t.Fatal(err)
	}
	if name, _ := adapter.Store.Meta(ctx, "chat_name:room"); name != "群改名后" {
		t.Fatal(name)
	}
	lock, err := adapter.Store.WriteDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if err := adapter.CacheChatName(short, "room", "群改名后"); err != nil {
		t.Fatal("unchanged name acquired writer lock", err)
	}
	if err := adapter.CacheChatName(short, "room", ""); err != nil {
		t.Fatal(err)
	}
}

func TestSolvedRenameUpdatesCachedDisplayName(t *testing.T) {
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "GET" {
			fmt.Fprint(writer, `{"code":0,"data":{"name":"真实任务群"}}`)
		} else {
			fmt.Fprint(writer, `{"code":0}`)
		}
	})
	ctx := context.Background()
	if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		if _, err := transaction.Exec("UPDATE rooms SET persistent=0 WHERE room_id='room'"); err != nil {
			return err
		}
		return transaction.SetMeta("room_state:room", "DONE_PAUSED")
	}); err != nil {
		t.Fatal(err)
	}
	if err := adapter.SyncNames(ctx); err != nil {
		t.Fatal(err)
	}
	if name, _ := adapter.Store.Meta(ctx, "chat_name:room"); name != "真实任务群" {
		t.Fatal("completion without human acceptance renamed the chat", name)
	}
	if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		return transaction.SetMeta("room_state:room", "SOLVED")
	}); err != nil {
		t.Fatal(err)
	}
	if err := adapter.SyncNames(ctx); err != nil {
		t.Fatal(err)
	}
	if name, _ := adapter.Store.Meta(ctx, "chat_name:room"); name != "[SOLVED] 真实任务群" {
		t.Fatal(name)
	}
}
