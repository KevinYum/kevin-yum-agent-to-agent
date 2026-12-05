package version

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"runtime"
)

var (
	Version = "dev"
	Commit  = ""
	BuiltAt = ""
)

type BuildInfo struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
	OS      string `json:"os"`
	Arch    string `json:"arch"`
	BuiltAt string `json:"built_at"`
}

func Info() BuildInfo {
	return BuildInfo{Version, Commit, runtime.GOOS, runtime.GOARCH, BuiltAt}
}

func Command(args []string, output io.Writer) error {
	flags := flag.NewFlagSet("version", flag.ContinueOnError)
	asJSON := flags.Bool("json", false, "Print build identity as JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("version takes no positional arguments")
	}
	if *asJSON {
		return json.NewEncoder(output).Encode(Info())
	}
	_, err := fmt.Fprintf(output, "%s %s %s/%s %s\n", Version, Commit, runtime.GOOS, runtime.GOARCH, BuiltAt)
	return err
}
