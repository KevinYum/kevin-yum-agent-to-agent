package reconciler

import (
	"strings"
	"testing"
)

// Model framework tails leaked after hundreds of blank lines in a real long-running turn.
func TestSanitizeModelReply(t *testing.T) {
	for _, test := range []struct {
		name, reply, want string
	}{
		{"incident", "正常正文" + strings.Repeat("\n", 200) + "ユーザー\n<USER_REQUEST>secret\n<SYSTEM_MESSAGE>secret", "正常正文"},
		{"request", "body\n<USER_REQUEST>\nsecret\n</USER_REQUEST>", "body"},
		{"system", "body\n<SYSTEM_MESSAGE>secret</SYSTEM_MESSAGE>", "body"},
		{"metadata", "body\n\n\n\n\n\n<ADDITIONAL_METADATA>secret", "body"},
		{"crlf", "body \t\r\n\r\n\r\n\r\n\r\n\r\nユーザー\r\n<USER_REQUEST>secret", "body"},
		{"only-template", "<SYSTEM_MESSAGE>secret", ""},
		{"ordinary", "Normal reply\n\nNext paragraph\n", "Normal reply\n\nNext paragraph\n"},
		{"inline-example", "The tag `<SYSTEM_MESSAGE>` is a framework tag.", "The tag `<SYSTEM_MESSAGE>` is a framework tag."},
		{"fenced-example", "Example:\n```xml\n<SYSTEM_MESSAGE>example</SYSTEM_MESSAGE>\n```\nDone", "Example:\n```xml\n<SYSTEM_MESSAGE>example</SYSTEM_MESSAGE>\n```\nDone"},
		{"tail-after-example", "Example:\n~~~xml\n<USER_REQUEST>example</USER_REQUEST>\n~~~\nDone\n<SYSTEM_MESSAGE>secret", "Example:\n~~~xml\n<USER_REQUEST>example</USER_REQUEST>\n~~~\nDone"},
		{"long-fence", "````xml\n<SYSTEM_MESSAGE>\n```\n<USER_REQUEST>\n````", "````xml\n<SYSTEM_MESSAGE>\n```\n<USER_REQUEST>\n````"},
		{"normal-spacing", "body" + strings.Repeat("\n", 200) + "More body", "body" + strings.Repeat("\n", 200) + "More body"},
		{"nonframework", "body\n<custom>example</custom>", "body\n<custom>example</custom>"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := sanitizeModelReply(test.reply); got != test.want {
				t.Fatalf("got %q want %q", got, test.want)
			}
		})
	}
}
