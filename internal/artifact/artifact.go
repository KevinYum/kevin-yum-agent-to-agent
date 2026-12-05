package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
)

var ErrPending = errors.New("artifact import pending")
var ticketPattern = regexp.MustCompile(`--ticket[ =]+["']?([A-Za-z0-9_-]+)`)

type Result struct {
	URL         string `json:"url"`
	Token       string `json:"token"`
	Name        string `json:"name"`
	Type        string `json:"type"`
	FolderToken string `json:"folder_token"`
	ArchivePath string `json:"archive_path"`
	Ticket      string `json:"ticket,omitempty"`
}

type ArtifactPublisher struct {
	Root       string
	Executable string
}

type publication struct {
	Date    string `json:"date"`
	Ticket  string `json:"ticket"`
	Started bool   `json:"started"`
	Result  Result `json:"result"`
}

type responseData struct {
	Ready       *bool         `json:"ready"`
	Ticket      string        `json:"ticket"`
	URL         string        `json:"url"`
	Token       string        `json:"token"`
	FileToken   string        `json:"file_token"`
	FolderToken string        `json:"folder_token"`
	Result      *responseData `json:"result"`
	Files       []struct {
		Name  string `json:"name"`
		Type  string `json:"type"`
		Token string `json:"token"`
	} `json:"files"`
	HasMore       bool   `json:"has_more"`
	NextPageToken string `json:"next_page_token"`
}

func save(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".artifact-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(data); err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func load(path string, target any) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(data, target)
}

func (publisher *ArtifactPublisher) call(ctx context.Context, directory string, args ...string) (responseData, error) {
	executable := publisher.Executable
	if executable == "" {
		executable = "lark-cli"
	}
	command := exec.CommandContext(ctx, executable, append(args, "--as", "user")...)
	command.Dir = directory
	var stderr bytes.Buffer
	command.Stderr = &stderr
	data, failure := command.Output()
	if failure != nil && len(data) == 0 {
		data = stderr.Bytes()
	}
	var envelope struct {
		OK    bool         `json:"ok"`
		Data  responseData `json:"data"`
		Error struct {
			Message string `json:"message"`
			Hint    string `json:"hint"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return responseData{}, fmt.Errorf("lark-cli response: %w", errors.Join(failure, err))
	}
	if match := ticketPattern.FindStringSubmatch(envelope.Error.Hint); len(match) > 1 && envelope.Data.Ticket == "" {
		envelope.Data.Ticket = match[1]
	}
	if failure != nil || !envelope.OK {
		return envelope.Data, fmt.Errorf("lark-cli: %s: %w", envelope.Error.Message, errors.Join(failure, errors.New("publication not confirmed")))
	}
	return envelope.Data, nil
}

func (publisher *ArtifactPublisher) folder(ctx context.Context, name, parent string) (string, error) {
	page := ""
	for {
		params, _ := json.Marshal(map[string]any{"folder_token": parent, "page_size": 200, "page_token": page})
		data, err := publisher.call(ctx, "", "drive", "files", "list", "--params", string(params))
		if err != nil {
			return "", err
		}
		for _, file := range data.Files {
			if file.Type == "folder" && file.Name == name {
				return file.Token, nil
			}
		}
		if !data.HasMore {
			break
		}
		if data.NextPageToken == "" || page == data.NextPageToken {
			return "", errors.New("folder pagination did not advance")
		}
		page = data.NextPageToken
	}
	args := []string{"drive", "+create-folder", "--name", name}
	if parent != "" {
		args = append(args, "--folder-token", parent)
	}
	data, err := publisher.call(ctx, "", args...)
	if err == nil && data.FolderToken == "" {
		err = errors.New("missing artifact folder token")
	}
	return data.FolderToken, err
}

func (publisher *ArtifactPublisher) Publish(ctx context.Context, source, name string, day time.Time) (Result, error) {
	source, err := filepath.Abs(source)
	if err != nil {
		return Result{}, err
	}
	content, err := os.ReadFile(source)
	if err != nil {
		return Result{}, err
	}
	if err := os.MkdirAll(publisher.Root, 0700); err != nil {
		return Result{}, err
	}
	lock, err := os.OpenFile(filepath.Join(publisher.Root, ".artifact.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return Result{}, err
	}
	defer lock.Close()
	for {
		err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return Result{}, err
		}
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	date := day.In(time.FixedZone("CST", 8*3600)).Format("2006-01-02")
	markdown := strings.EqualFold(filepath.Ext(source), ".md")
	if name == "" {
		name = filepath.Base(source)
		if markdown {
			name = strings.TrimSuffix(name, filepath.Ext(name))
		}
	}
	digest := sha256.Sum256(append([]byte(source+"\x00"+name+"\x00"), content...))
	journal := filepath.Join(publisher.Root, ".artifact-"+hex.EncodeToString(digest[:])+".json")
	var state publication
	if err := load(journal, &state); err != nil {
		return Result{}, err
	}
	if state.Date != "" {
		date = state.Date
	} else {
		state.Date = date
	}
	if state.Result.URL != "" {
		return state.Result, nil
	}
	if state.Started && state.Ticket == "" {
		return Result{}, errors.New("artifact upload outcome unknown; inspect delivery before retrying")
	}
	cachePath := filepath.Join(publisher.Root, ".artifact-folders.json")
	var cache struct {
		FolderToken string            `json:"folder_token"`
		Dates       map[string]string `json:"dates"`
	}
	if err := load(cachePath, &cache); err != nil {
		return Result{}, err
	}
	if cache.Dates == nil {
		cache.Dates = make(map[string]string)
	}
	if cache.FolderToken == "" {
		cache.FolderToken, err = publisher.folder(ctx, "A2A 产物", "")
		if err != nil {
			return Result{}, err
		}
		if err := save(cachePath, cache); err != nil {
			return Result{}, err
		}
	}
	if cache.Dates[date] == "" {
		cache.Dates[date], err = publisher.folder(ctx, date, cache.FolderToken)
		if err != nil {
			return Result{}, err
		}
		if err := save(cachePath, cache); err != nil {
			return Result{}, err
		}
	}
	args := []string{"drive", "+upload", "--file", "./" + filepath.Base(source), "--folder-token", cache.Dates[date], "--name", name}
	if markdown {
		args[1] = "+import"
		args = append(args, "--type", "docx")
	}
	if state.Ticket != "" {
		args = []string{"drive", "+task_result", "--scenario", "import", "--ticket", state.Ticket}
	}
	state.Started = true
	if err := save(journal, state); err != nil {
		return Result{}, err
	}
	data, failure := publisher.call(ctx, filepath.Dir(source), args...)
	if data.Ticket != "" {
		state.Ticket = data.Ticket
	}
	if err := save(journal, state); err != nil {
		return Result{}, err
	}
	if failure != nil {
		return Result{Ticket: state.Ticket}, failure
	}
	if data.Ready != nil && !*data.Ready {
		return Result{Ticket: state.Ticket}, ErrPending
	}
	if data.Result != nil {
		data = *data.Result
	}
	kind := "file"
	if markdown {
		kind = "docx"
	}
	token := data.Token
	if token == "" {
		token = data.FileToken
	}
	address := data.URL
	if address == "" && token != "" {
		address = "https://www.feishu.cn/" + kind + "/" + token
	}
	if address == "" {
		return Result{Ticket: state.Ticket}, errors.New("artifact publication returned no URL")
	}
	state.Result = Result{URL: address, Token: token, Name: name, Type: kind, FolderToken: cache.Dates[date], ArchivePath: "A2A 产物/" + date + "/"}
	return state.Result, save(journal, state)
}
