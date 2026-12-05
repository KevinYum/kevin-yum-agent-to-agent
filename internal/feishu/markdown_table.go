package feishu

import (
	"encoding/json"
	"regexp"
	"strconv"
	"strings"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

const (
	maxReplyCardBytes = 28 * 1024
	// ReplyCardWithContext appends a timestamp after rendering.
	replyBodyBudget = maxReplyCardBytes - 512
	maxNativeTables = 5
)

var tableDelimiter = regexp.MustCompile(`^:?-+:?$`)
var tableNumber = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?%?(?:\s*/\s*[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)%?)?$`)

func markdownElement(text string) map[string]string {
	return map[string]string{"tag": "markdown", "content": text}
}

type markdownTable struct {
	headers []string
	align   []string
	rows    [][]string
	end     int
}

// splitTableRow recognizes escaped pipes, including those inside inline code.
func splitTableRow(line string) ([]string, bool) {
	line = strings.TrimSpace(line)
	var cells []string
	var cell strings.Builder
	pipes, trailing := 0, false
	for i := 0; i < len(line); i++ {
		trailing = false
		if line[i] == '\\' && i+1 < len(line) {
			if line[i+1] != '|' {
				cell.WriteByte(line[i])
			}
			i++
			cell.WriteByte(line[i])
		} else if line[i] == '|' {
			cells = append(cells, strings.TrimSpace(cell.String()))
			cell.Reset()
			pipes++
			trailing = true
		} else {
			cell.WriteByte(line[i])
		}
	}
	cells = append(cells, strings.TrimSpace(cell.String()))
	if strings.HasPrefix(line, "|") {
		cells = cells[1:]
	}
	if trailing {
		cells = cells[:len(cells)-1]
	}
	return cells, pipes > 0 && len(cells) > 0
}

func indentedCode(line string) bool {
	spaces := 0
	for _, char := range line {
		switch char {
		case ' ':
			spaces++
		case '\t':
			spaces += 4 - spaces%4
		default:
			return false
		}
		if spaces >= 4 {
			return true
		}
	}
	return false
}

func fenceMarker(line string) (byte, int, string) {
	if indentedCode(line) {
		return 0, 0, ""
	}
	line = strings.TrimSpace(line)
	if len(line) < 3 || (line[0] != '`' && line[0] != '~') {
		return 0, 0, ""
	}
	n := 1
	for n < len(line) && line[n] == line[0] {
		n++
	}
	if n < 3 {
		return 0, 0, ""
	}
	return line[0], n, strings.TrimSpace(line[n:])
}

func tableHeader(lines []string, start int) (markdownTable, bool) {
	if start+1 >= len(lines) || indentedCode(lines[start]) || indentedCode(lines[start+1]) {
		return markdownTable{}, false
	}
	headers, ok := splitTableRow(lines[start])
	delimiters, _ := splitTableRow(lines[start+1])
	if !ok || len(headers) != len(delimiters) {
		return markdownTable{}, false
	}
	align := make([]string, len(headers))
	for i, delimiter := range delimiters {
		if !tableDelimiter.MatchString(delimiter) {
			return markdownTable{}, false
		}
		align[i] = "left"
		if strings.HasSuffix(delimiter, ":") {
			align[i] = "right"
			if strings.HasPrefix(delimiter, ":") {
				align[i] = "center"
			}
		}
	}
	return markdownTable{headers: headers, align: align, end: start + 2}, true
}

func readMarkdownTable(lines []string, start int) (markdownTable, bool) {
	table, ok := tableHeader(lines, start)
	if !ok {
		return table, false
	}
	for table.end < len(lines) {
		line := lines[table.end]
		marker, _, _ := fenceMarker(line)
		if indentedCode(line) || marker != 0 {
			break
		}
		if _, next := tableHeader(lines, table.end); next {
			break
		}
		cells, hasPipe := splitTableRow(line)
		if !hasPipe {
			break
		}
		row := make([]string, len(table.headers))
		copy(row, cells)
		table.rows = append(table.rows, row)
		table.end++
	}
	return table, true
}

func stripTableTicks(text string) string {
	return strings.ReplaceAll(text, "`", "")
}

func numericTableColumn(header string, rows [][]string, column int) bool {
	header = strings.ToLower(strings.TrimSpace(header))
	if strings.Contains(header, "δ") || header == "delta" {
		return true
	}
	switch header {
	case "题号", "编号", "id", "case", "case id":
		return false
	}
	found := false
	for _, row := range rows {
		value := strings.TrimSpace(stripTableTicks(row[column]))
		value = markdownLinks.ReplaceAllString(value, "$1")
		value = strings.ReplaceAll(strings.ReplaceAll(value, "**", ""), "__", "")
		switch strings.ToUpper(value) {
		case "", "-", "—", "N/A", "NA":
			continue
		}
		if !tableNumber.MatchString(value) {
			return false
		}
		found = true
	}
	return found
}

func (table markdownTable) element() map[string]any {
	columns := make([]any, len(table.headers))
	rows := make([]any, len(table.rows))
	for i, header := range table.headers {
		header = stripTableTicks(header)
		align := table.align[i]
		if numericTableColumn(header, table.rows, i) {
			align = "right"
		}
		dataType := "text"
		for _, row := range table.rows {
			if strings.Contains(row[i], "**") || strings.Contains(row[i], "__") || markdownLinks.MatchString(row[i]) {
				dataType = "lark_md"
				break
			}
		}
		columns[i] = map[string]any{
			"name": "c" + strconv.Itoa(i), "display_name": header,
			"width": "auto", "horizontal_align": align, "data_type": dataType,
		}
	}
	for i, source := range table.rows {
		row := make(map[string]string, len(source))
		for j, value := range source {
			row["c"+strconv.Itoa(j)] = stripTableTicks(value)
		}
		rows[i] = row
	}
	return map[string]any{
		"tag": "table", "columns": columns, "rows": rows,
		"freeze_first_column": true, "page_size": 10, "row_height": "low",
		"header_style": map[string]any{
			"text_align": "left", "text_size": "normal", "background_style": "grey", "bold": true,
		},
	}
}

func markdownTableElements(text string, limit int) []any {
	lines := strings.SplitAfter(text, "\n")
	elements := []any{}
	var pending strings.Builder
	flush := func() {
		if pending.Len() > 0 {
			elements = append(elements, markdownElement(pending.String()))
			pending.Reset()
		}
	}
	var fence byte
	fenceLength, tables := 0, 0
	for i := 0; i < len(lines); {
		marker, length, rest := fenceMarker(lines[i])
		if fence != 0 {
			if marker == fence && length >= fenceLength && rest == "" {
				fence = 0
			}
		} else if marker != 0 && (marker != '`' || !strings.Contains(rest, "`")) {
			fence, fenceLength = marker, length
		} else if table, ok := readMarkdownTable(lines, i); ok {
			// Feishu allows at most 50 columns and five root-level tables.
			if tables < limit && len(table.headers) <= 50 {
				flush()
				elements = append(elements, table.element())
				tables++
			} else {
				pending.WriteString(stripTableTicks(strings.Join(lines[i:table.end], "")))
			}
			i = table.end
			continue
		}
		pending.WriteString(lines[i])
		i++
	}
	flush()
	if len(elements) == 0 {
		elements = append(elements, markdownElement(""))
	}
	return elements
}

func fitsReplyCard(card map[string]any) bool {
	encoded, err := json.Marshal(card)
	return err == nil && len(encoded) <= replyBodyBudget
}

func replyTableCard(title, text, color, imgKey string, buttons ...Button) map[string]any {
	build := func(body string, elements []any) map[string]any {
		card := cardWithElements(title, body, color, imgKey, elements, buttons...)
		card["config"].(map[string]any)["width_mode"] = "fill"
		return card
	}
	card := build(text, markdownTableElements(text, maxNativeTables))
	if fitsReplyCard(card) {
		return card
	}
	// Prefer a complete Markdown fallback before dropping any report content.
	elements := markdownTableElements(text, 0)
	cleaned := elements[0].(map[string]string)["content"]
	card = build(cleaned, elements)
	if fitsReplyCard(card) {
		return card
	}
	const notice = "\n\n正文过长，卡片仅显示节选；完整报告需通过 a2a ctl artifact publish 发布并补充飞书链接。"
	title = workflow.Truncate(title, 120)
	if len(color) > 20 {
		color = "blue"
	}
	if !fitsReplyCard(build(notice, []any{markdownElement(notice)})) {
		imgKey, buttons = "", nil
	}
	runes := []rune(cleaned)
	low, high := 0, len(runes)
	for low < high {
		middle := low + (high-low+1)/2
		body := string(runes[:middle]) + notice
		if fitsReplyCard(build(body, []any{markdownElement(body)})) {
			low = middle
		} else {
			high = middle - 1
		}
	}
	body := string(runes[:low]) + notice
	return build(body, []any{markdownElement(body)})
}
