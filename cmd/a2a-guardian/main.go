package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/version"
)

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) > 0 && args[0] == "version" {
		return version.Command(args[1:], os.Stdout)
	}
	if len(args) == 0 || (args[0] != "run" && args[0] != "ensure") {
		return errors.New("usage: a2a-guardian version [--json] | run|ensure --bin-dir DIR --socket PATH [--health-url URL | --ready-file PATH] [--probation 10m] [--webhook-file PATH] -- hub|node [args]")
	}
	flags := flag.NewFlagSet("guardian", flag.ContinueOnError)
	directory := flags.String("bin-dir", "bin", "Versioned binary directory")
	socket := flags.String("socket", "tasks/guardian.sock", "Control Unix socket")
	address := flags.String("health-url", "http://127.0.0.1:8788/healthz", "Local Hub liveness endpoint")
	readyFile := flags.String("ready-file", "", "Node readiness JSON file (instead of HTTP)")
	probation := flags.Duration("probation", 10*time.Minute, "Continuous healthy time before promotion")
	webhookFile := flags.String("webhook-file", "", "0600 custom bot webhook file")
	lockFD := flags.Int("lock-fd", -1, "Inherited ensure lock")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	explicitHealth := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "health-url" {
			explicitHealth = true
		}
	})
	if *probation <= 0 || (*readyFile != "" && explicitHealth) {
		return errors.New("positive --probation and exactly one health mode required")
	}
	parsed, err := url.Parse(*address)
	if *readyFile == "" && (err != nil || parsed.Scheme != "http" || !net.ParseIP(parsed.Hostname()).IsLoopback()) {
		return errors.New("health URL must be loopback HTTP")
	}
	if err := os.MkdirAll(filepath.Dir(*socket), 0700); err != nil {
		return err
	}
	var lock *os.File
	if *lockFD >= 0 {
		lock = os.NewFile(uintptr(*lockFD), "guardian-lock")
	} else {
		lock, err = os.OpenFile(*socket+".lock", os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
	}
	defer lock.Close()
	syscall.CloseOnExec(int(lock.Fd()))
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) && args[0] == "ensure" {
			return nil
		}
		return err
	}
	if args[0] == "ensure" {
		executable, err := os.Executable()
		if err != nil {
			return err
		}
		childArgs := append([]string{"run", "--lock-fd=3"}, args[1:]...)
		command := exec.Command(executable, childArgs...)
		command.ExtraFiles = []*os.File{lock}
		command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		log, err := os.OpenFile(*socket+".log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		defer log.Close()
		command.Stdout, command.Stderr = log, log
		if err := command.Start(); err != nil {
			return err
		}
		fmt.Println(command.Process.Pid)
		return command.Process.Release()
	}
	webhook := ""
	if *webhookFile != "" {
		info, err := os.Stat(*webhookFile)
		if err != nil {
			return err
		}
		if info.Mode().Perm()&0077 != 0 {
			return errors.New("webhook file must be private")
		}
		data, err := os.ReadFile(*webhookFile)
		if err != nil {
			return err
		}
		webhook = strings.TrimSpace(string(data))
	}
	hubArgs := flags.Args()
	if len(hubArgs) == 0 {
		return errors.New("Hub command arguments are required after --")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	guard := guardian{directory: *directory, socket: *socket, healthURL: *address, webhook: webhook, readyFile: *readyFile, probation: *probation,
		args: hubArgs, client: &http.Client{Timeout: 3 * time.Second},
		restarts: make(chan struct{}, 1)}
	return guard.run(ctx)
}
