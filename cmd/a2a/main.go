package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/artifact"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/hub"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/node"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/version"
)

func main() {
	if err := run(); err != nil {
		if errors.Is(err, node.ErrUpgradeRestart) {
			os.Exit(75)
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return errors.New("usage: a2a version|hub|node|ctl [options]")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var err error
	switch os.Args[1] {
	case "version":
		err = version.Command(os.Args[2:], os.Stdout)
	case "hub":
		err = runHub(ctx, os.Args[2:])
	case "node":
		err = runNode(ctx, os.Args[2:])
	case "ctl":
		err = runCtl(ctx, os.Args[2:])
	case "--help", "-h":
		fmt.Println("a2a version [--json]\na2a hub --config PATH\na2a node --hub-url URL --node-id mac|boe-cn --token TOKEN --state-dir PATH [--cert-sha256 SHA256] [--bin-dir PATH] [--guardian-socket PATH] [--ready-file PATH]\na2a ctl [--socket PATH] fleet|hub|room|role|workflow|turn|say|dispatch|timer|artifact|migrate-v1|feishu-probe")
	default:
		err = errors.New("unknown subcommand")
	}
	if ctx.Err() != nil || errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}

func privateFile(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("credential file must not be accessible by group or others")
	}
	return os.ReadFile(path)
}

func runHub(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("hub", flag.ContinueOnError)
	path := flags.String("config", "", "Private JSON configuration")
	if err := flags.Parse(args); err != nil {
		return err
	}
	data, err := privateFile(*path)
	if err != nil {
		return err
	}
	var config hub.Config
	if err := json.Unmarshal(data, &config); err != nil {
		return err
	}
	control, err := hub.Open(ctx, config)
	if err != nil {
		return err
	}
	defer control.Close()
	return control.Run(ctx)
}

func runNode(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("node", flag.ContinueOnError)
	address := flags.String("hub-url", "", "Hub WebSocket URL")
	name := flags.String("node-id", "", "Node name")
	flags.StringVar(name, "name", "", "Alias for --node-id")
	token := flags.String("token", os.Getenv("A2A_NODE_TOKEN"), "Bearer token (prefer file or environment)")
	tokenFile := flags.String("token-file", "", "Bearer token file")
	directory := flags.String("state-dir", "", "Local node state directory")
	fingerprint := flags.String("cert-sha256", "", "Pinned certificate SHA-256")
	binDir := flags.String("bin-dir", "", "Enable self-upgrade using versioned binaries")
	guardianSocket := flags.String("guardian-socket", "", "Optional guardian restart Unix socket")
	readyFile := flags.String("ready-file", "", "Atomic node readiness JSON file")
	flags.StringVar(fingerprint, "tls-fingerprint", "", "Alias for --cert-sha256")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *directory == "" {
		return fmt.Errorf("--state-dir is required")
	}
	parsed, err := url.Parse(*address)
	if err != nil {
		return err
	}
	if parsed.Scheme == "ws" && !net.ParseIP(parsed.Hostname()).IsLoopback() {
		return errors.New("plaintext node transport is restricted to loopback")
	}
	if parsed.Scheme == "wss" && *fingerprint == "" {
		return errors.New("WSS requires --cert-sha256")
	}
	if *tokenFile != "" {
		data, err := privateFile(*tokenFile)
		if err != nil {
			return err
		}
		*token = strings.TrimSpace(string(data))
	}
	client, err := node.HTTPClient(*fingerprint)
	if err != nil {
		return err
	}
	executor, err := node.Open(*name, *directory)
	if err != nil {
		return err
	}
	executor.Client, executor.HubURL, executor.Token = client, *address, *token
	executor.BinDir, executor.GuardianSocket, executor.ReadyFile = *binDir, *guardianSocket, *readyFile
	return executor.Run(ctx)
}

func runCtl(ctx context.Context, args []string) error {
	global := flag.NewFlagSet("ctl", flag.ContinueOnError)
	defaultSocket := os.Getenv("A2A_ADMIN_SOCKET")
	if defaultSocket == "" {
		defaultSocket = "tasks/admin.sock"
	}
	socket := global.String("socket", defaultSocket, "Hub admin Unix socket")
	if err := global.Parse(args); err != nil {
		return err
	}
	args = global.Args()
	if len(args) == 0 {
		return errors.New("ctl requires an operation")
	}
	operation := args[0]
	args = args[1:]
	switch operation {
	case "hub", "fleet", "room", "role", "timer", "artifact", "workflow", "turn":
		if len(args) == 0 {
			return errors.New("missing action")
		}
		operation += " " + args[0]
		args = args[1:]
	case "feishu-probe":
		return probe(ctx, args)
	}
	command := hub.Command{Operation: operation}
	defaultRole, defaultTurn := "coordinator", os.Getenv("A2A_TURN_ID")
	if operation == "turn cancel" {
		defaultRole, defaultTurn = "", ""
	}
	flags := flag.NewFlagSet(operation, flag.ContinueOnError)
	flags.StringVar(&command.Version, "version", "", "Release version")
	flags.StringVar(&command.Nodes, "nodes", "all", "Fleet targets: all or comma-separated node names")
	flags.BoolVar(&command.Hub, "hub", false, "Schedule smooth Hub restart")
	flags.BoolVar(&command.Force, "force", false, "Cancel active node turns before upgrade")
	flags.StringVar(&command.BinDir, "bin-dir", "", "Stage Hub release in versioned binary directory")
	flags.StringVar(&command.Template, "template", "", "dev-ship, batch-case, quick-fix or none")
	flags.StringVar(&command.Step, "step", "", "Workflow step ID")
	flags.StringVar(&command.WorkflowID, "wf", "", "Workflow stage ID (default: current)")
	flags.BoolVar(&command.Activate, "activate", false, "Atomically activate the next workflow stage")
	flags.StringVar(&command.Approve, "approve", "", "Atomically approve an initial root gate on activation")
	flags.IntVar(&command.ExpectRev, "expect-rev", -1, "Expected current workflow revision")
	flags.StringVar(&command.ApproveGate, "approve-gate", "", "Approve a waiting gate when the revision is confirmed")
	flags.StringVar(&command.Summary, "summary", "", "Workflow revision summary")
	flags.BoolVar(&command.Discard, "discard", false, "Discard the pending workflow revision")
	spec := flags.String("spec", "", "Workflow spec JSON")
	flags.StringVar(&command.Room.RoomID, "room", os.Getenv("A2A_ROOM_ID"), "Room ID")
	flags.StringVar(&command.Room.RoomID, "room-id", os.Getenv("A2A_ROOM_ID"), "Alias for --room")
	flags.StringVar(&command.Room.Slug, "slug", "", "Room slug")
	flags.StringVar(&command.Room.ChatID, "chat-id", "", "Existing Feishu chat ID")
	flags.StringVar(&command.Room.Kind, "kind", "task", "task or concierge")
	flags.BoolVar(&command.Room.Persistent, "persistent", false, "Protect room from close")
	flags.StringVar(&command.Agent.RoleID, "role", defaultRole, "Role ID")
	flags.StringVar(&command.Agent.Node, "node", "", "Node name")
	flags.StringVar(&command.Agent.Runner, "runner", "", "agy, codex or claude")
	flags.StringVar(&command.Agent.Model, "model", "", "Model")
	flags.StringVar(&command.Agent.Provider, "provider", "", "Model provider")
	flags.StringVar(&command.Agent.Workdir, "workdir", "", "Node-local working directory")
	flags.StringVar(&command.Agent.Playbook, "playbook", "", "Role playbook")
	flags.BoolVar(&command.Agent.Readonly, "readonly", false, "Allow shared workdir")
	flags.StringVar(&command.TurnID, "turn-id", defaultTurn, "Calling turn, or target turn for turn cancel")
	flags.StringVar(&command.MessageID, "message-id", "", "Stable retry ID for say")
	flags.StringVar(&command.Text, "text", "", "Message or timer prompt")
	flags.StringVar(&command.Path, "path", "", "Artifact or v1 tasks path")
	flags.StringVar(&command.Path, "file", "", "Alias for --path")
	flags.StringVar(&command.Name, "name", "", "Artifact display name")
	due := flags.String("at", "", "Timer RFC3339 absolute timestamp")
	flags.IntVar(&command.Timer.Remaining, "count", 1, "Finite number of firings")
	interval := flags.Duration("interval", 0, "Repeat interval")
	local := flags.Bool("local", false, "Publish artifact from this node, without Hub or DB")
	root := flags.String("state-dir", "tasks", "Local artifact cache directory")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if operation == "turn cancel" && (command.Room.RoomID == "" || (command.TurnID == "") == (command.Agent.RoleID == "")) {
		return errors.New("turn cancel requires --room and exactly one of --turn-id or --role")
	}
	if command.Path == "" && len(flags.Args()) == 1 {
		command.Path = flags.Args()[0]
	}
	if operation == "workflow set" || operation == "workflow next" || operation == "workflow revise" {
		if *spec != "" {
			command.Spec = json.RawMessage(*spec)
		}
		if command.Path != "" {
			if *spec != "" || command.Template != "" {
				return errors.New("choose one of --file, --spec or --template")
			}
			data, err := os.ReadFile(command.Path)
			if err != nil {
				return err
			}
			command.Spec = data
			command.Path = ""
		}
	}
	if operation == "timer set" {
		parsed, err := time.Parse(time.RFC3339, *due)
		if err != nil {
			return err
		}
		command.Timer.RoomID, command.Timer.RoleID, command.Timer.Body = command.Room.RoomID, command.Agent.RoleID, command.Text
		command.Timer.DueAt, command.Timer.Interval = parsed.Unix(), int64(interval.Seconds())
	}
	if operation == "artifact publish" && *local {
		publisher := artifact.ArtifactPublisher{Root: *root}
		result, err := publisher.Publish(ctx, command.Path, command.Name, time.Now())
		_ = json.NewEncoder(os.Stdout).Encode(result)
		return err
	}
	if command.Path != "" {
		absolute, err := filepath.Abs(command.Path)
		if err != nil {
			return err
		}
		command.Path = absolute
	}
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, "POST", "http://hub/ctl", bytes.NewReader(data))
	if err != nil {
		return err
	}
	client := hub.UnixClient(*socket)
	defer client.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if _, err := io.Copy(os.Stdout, response.Body); err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("admin command failed: HTTP %d", response.StatusCode)
	}
	return nil
}

func probe(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("feishu-probe", flag.ContinueOnError)
	appID := flags.String("app-id", "", "Feishu app ID")
	root := flags.String("root", "", "Hub root to lock while probing")
	secretFile := flags.String("secret-file", "", "0600 app secret file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *root != "" {
		if err := os.MkdirAll(*root, 0700); err != nil {
			return err
		}
		lock, err := os.OpenFile(filepath.Join(*root, ".hub.lock"), os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		defer lock.Close()
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			return errors.New("another Hub owns this root")
		}
	}
	secret, err := privateFile(*secretFile)
	if err != nil {
		return err
	}
	adapter := feishu.New(nil, nil, "", func() {})
	socket, err := adapter.WS(*appID, strings.TrimSpace(string(secret)))
	if err != nil {
		return err
	}
	probeContext, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- socket.Start(probeContext) }()
	connected := false
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			_ = json.NewEncoder(os.Stdout).Encode(map[string]bool{"ws_connected": connected})
			if connected {
				return nil
			}
			return errors.Join(errors.New("no ready connection within five seconds"), err)
		case <-ticker.C:
			connected = connected || adapter.Connected()
		}
	}
}
