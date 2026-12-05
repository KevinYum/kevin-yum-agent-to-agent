package version

import (
	"bytes"
	"encoding/json"
	"runtime"
	"testing"
)

func TestIdentityAndCommand(t *testing.T) {
	identity := Info()
	if identity.Version != "dev" || identity.Commit != "" || identity.BuiltAt != "" || identity.OS != runtime.GOOS || identity.Arch != runtime.GOARCH {
		t.Fatal(identity)
	}
	var output bytes.Buffer
	if err := Command([]string{"--json"}, &output); err != nil {
		t.Fatal(err)
	}
	var decoded BuildInfo
	if err := json.Unmarshal(output.Bytes(), &decoded); err != nil || decoded != identity {
		t.Fatal(decoded, err)
	}
	output.Reset()
	if err := Command(nil, &output); err != nil || output.Len() == 0 {
		t.Fatal(err)
	}
	if Command([]string{"extra"}, &output) == nil {
		t.Fatal("accepted positional argument")
	}
}
