package reconciler

import (
	"regexp"
	"strings"
)

// Match framework blocks at line boundaries, not inline prose or quoted examples.
var degradedReplyTail = regexp.MustCompile(`(?m)(?:\r?\n){6,}[ \t]*(?:ユーザー\r?\n[ \t]*)?<(?:USER_REQUEST|SYSTEM_MESSAGE|ADDITIONAL_METADATA)>|^[ \t]*(?:ユーザー\r?\n[ \t]*)?<(?:SYSTEM_MESSAGE|USER_REQUEST)>`)

func sanitizeModelReply(reply string) string {
	cursor, fence := 0, ""
	for _, location := range degradedReplyTail.FindAllStringIndex(reply, -1) {
		for _, line := range strings.Split(reply[cursor:location[0]], "\n") {
			line = strings.TrimSpace(line)
			if fence != "" {
				if strings.HasPrefix(line, fence) && strings.Trim(line, string(fence[0])) == "" {
					fence = ""
				}
			} else if strings.HasPrefix(line, "```") || strings.HasPrefix(line, "~~~") {
				marker := line[0]
				count := 0
				for count < len(line) && line[count] == marker {
					count++
				}
				fence = line[:count]
			}
		}
		if fence == "" {
			return strings.TrimRight(reply[:location[0]], " \t\r\n")
		}
		cursor = location[0]
	}
	return reply
}
