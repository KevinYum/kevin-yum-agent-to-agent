package feishu

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

const scoreTable = "| `题号` | `A/L` | `Δ` | 状态 |\n| --- | --- | --- | --- |\n| `NM06` | `1.00/0.66` | `+0.34` | S5 已测 |\n"

func cardElements(card map[string]any) []any {
	return card["body"].(map[string]any)["elements"].([]any)
}

func nativeTables(elements []any) []map[string]any {
	var tables []map[string]any
	for _, element := range elements {
		if value, ok := element.(map[string]any); ok && value["tag"] == "table" {
			tables = append(tables, value)
		}
	}
	return tables
}

func TestMarkdownTableNativeScores(t *testing.T) {
	// Inline code in Markdown table headers/cells used to leak or clip on mobile.
	card := Card("进展", scoreTable, "blue")
	if card["config"].(map[string]any)["width_mode"] != "fill" {
		t.Fatal(card)
	}
	tables := nativeTables(cardElements(card))
	if len(tables) != 1 {
		t.Fatal(card)
	}
	table := tables[0]
	if table["page_size"] != 10 || table["row_height"] != "low" || table["freeze_first_column"] != true {
		t.Fatal(table)
	}
	columns := table["columns"].([]any)
	for i, expected := range []struct{ name, align string }{
		{"题号", "left"}, {"A/L", "right"}, {"Δ", "right"}, {"状态", "left"},
	} {
		column := columns[i].(map[string]any)
		if column["display_name"] != expected.name || column["horizontal_align"] != expected.align ||
			column["width"] != "auto" || column["data_type"] != "text" {
			t.Fatal(column)
		}
	}
	row := table["rows"].([]any)[0].(map[string]string)
	if row["c0"] != "NM06" || row["c1"] != "1.00/0.66" || row["c2"] != "+0.34" {
		t.Fatal(row)
	}
	raw, _ := json.Marshal(card)
	if strings.Contains(string(raw), "`") {
		t.Fatal(string(raw))
	}
}

func TestMarkdownTableNumericAndRichColumns(t *testing.T) {
	text := "题号 | 数值 | 比率 | Δ | 正文 | 链接 | 居中\n" +
		"--- | --- | --- | --- | :---: | --- | :---:\n" +
		"56 | -0.34 | 25.00% | N/A | **已完成** | [报告](https://example.test) | 文本\n" +
		"57 | 1.20e-3 | N/A | - | 正常 | 无 | 文字\n"
	table := nativeTables(cardElements(Card("", text, "blue")))[0]
	columns := table["columns"].([]any)
	for i, expected := range []struct{ kind, align string }{
		{"text", "left"}, {"text", "right"}, {"text", "right"}, {"text", "right"},
		{"lark_md", "center"}, {"lark_md", "left"}, {"text", "center"},
	} {
		column := columns[i].(map[string]any)
		if column["data_type"] != expected.kind || column["horizontal_align"] != expected.align {
			t.Fatal(i, column)
		}
	}
	row := table["rows"].([]any)[0].(map[string]string)
	if row["c4"] != "**已完成**" || row["c5"] != "[报告](https://example.test)" {
		t.Fatal(row)
	}
}

func TestMarkdownTableMixedTextAndLimitFallback(t *testing.T) {
	var text strings.Builder
	text.WriteString("前言 `保留`\n\n")
	for i := 0; i < 7; i++ {
		text.WriteString(scoreTable)
		fmt.Fprintf(&text, "\n正文 %d `保留`\n\n", i)
	}
	elements := cardElements(Card("标题", text.String(), "blue"))
	if len(nativeTables(elements)) != 5 || len(elements) != 11 {
		t.Fatal(elements)
	}
	if elements[0].(map[string]string)["content"] != "前言 `保留`\n\n" {
		t.Fatal(elements[0])
	}
	for i := 0; i < 4; i++ {
		middle := elements[2+i*2].(map[string]string)["content"]
		if middle != fmt.Sprintf("\n正文 %d `保留`\n\n", i) {
			t.Fatal(middle)
		}
	}
	fallback := elements[len(elements)-1].(map[string]string)["content"]
	if strings.Count(fallback, "| 题号 | A/L | Δ | 状态 |") != 2 ||
		strings.Contains(fallback, "`NM06`") || !strings.Contains(fallback, "正文 6 `保留`") {
		t.Fatal(fallback)
	}
}

func TestMarkdownTableCodeFencesRemainUntouched(t *testing.T) {
	for _, fenced := range []string{
		"```markdown\n" + scoreTable + "```\n",
		"~~~~\n" + scoreTable + "~~~\n" + scoreTable + "~~~~\n",
		"````\n```\n" + scoreTable + "````\n",
		"```markdown\n" + scoreTable,
		"    | `x` | `y` |\n    | --- | --- |\n    | `1` | `2` |\n",
		"\t| `x` | `y` |\n\t| --- | --- |\n",
		" \t| `x` | `y` |\n \t| --- | --- |\n",
	} {
		t.Run(fenced[:min(12, len(fenced))], func(t *testing.T) {
			elements := markdownTableElements(fenced, maxNativeTables)
			if len(elements) != 1 || elements[0].(map[string]string)["content"] != fenced {
				t.Fatal(elements)
			}
		})
	}
	text := "~~~\n" + scoreTable + "~~~\n\n" + scoreTable
	if len(nativeTables(markdownTableElements(text, maxNativeTables))) != 1 {
		t.Fatal("table after closing fence not converted")
	}
	text = strings.Repeat(scoreTable+"\n", 6) + "```\n" + scoreTable + "```\n"
	elements := markdownTableElements(text, maxNativeTables)
	last := elements[len(elements)-1].(map[string]string)["content"]
	if !strings.Contains(last, "```\n"+scoreTable+"```\n") ||
		!strings.Contains(last, "| 题号 | A/L | Δ | 状态 |") {
		t.Fatal("fallback must clean tables but preserve fenced code", last)
	}
}

func TestMarkdownTableGFMRowsAndMalformedInput(t *testing.T) {
	for _, test := range []struct {
		name, text string
		rows       []map[string]string
	}{
		{"escaped pipes", "| A | B |\n| - | - |\n| `a\\|b` | x\\\\|extra|\n",
			[]map[string]string{{"c0": "a|b", "c1": "x\\\\"}}},
		{"ragged rows", "A | B\n:-- | --:\n| 1 |\n2 | 3 | ignored\n",
			[]map[string]string{{"c0": "1", "c1": ""}, {"c0": "2", "c1": "3"}}},
		{"single column", "| A |\n| - |\n| value |\n",
			[]map[string]string{{"c0": "value"}}},
		{"header only", "| A | B |\n| --- | --- |\n", nil},
		{"CRLF", "| A | B |\r\n| --- | --- |\r\n| 文 | 字 |\r\n",
			[]map[string]string{{"c0": "文", "c1": "字"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			tables := nativeTables(markdownTableElements(test.text, maxNativeTables))
			if len(tables) != 1 {
				t.Fatal(tables)
			}
			rows := tables[0]["rows"].([]any)
			if len(rows) != len(test.rows) {
				t.Fatal(rows)
			}
			for i, expected := range test.rows {
				row := rows[i].(map[string]string)
				for key, value := range expected {
					if row[key] != value {
						t.Fatal(row, expected)
					}
				}
			}
		})
	}
	for _, text := range []string{
		"a | b\nnot a delimiter\n", "| A | B |\n| --- |\n", "Heading\n---\n",
		"| `A` | B |\n| nope | --- |\n", "a \\| b\n---\n",
	} {
		elements := markdownTableElements(text, maxNativeTables)
		if len(elements) != 1 || elements[0].(map[string]string)["content"] != text {
			t.Fatal(elements)
		}
	}
	wide := "|" + strings.Repeat(" `H` |", 51) + "\n|" + strings.Repeat(" --- |", 51) + "\n"
	elements := markdownTableElements(wide, maxNativeTables)
	if len(nativeTables(elements)) != 0 || strings.Contains(elements[0].(map[string]string)["content"], "`") {
		t.Fatal("unsupported column count must fall back safely", elements)
	}
}

func TestMarkdownTableImageButtonsAndPinnedIsolation(t *testing.T) {
	button := Button{Text: "报告", URL: "https://example.test/report"}
	card := CardWithImage("进展", scoreTable, "blue", "img_key", button)
	elements := cardElements(card)
	if len(elements) != 3 || elements[0].(map[string]any)["tag"] != "img" ||
		elements[1].(map[string]any)["tag"] != "table" || elements[2].(map[string]any)["tag"] != "button" {
		t.Fatal(card)
	}
	if elements[0].(map[string]any)["img_key"] != "img_key" ||
		elements[2].(map[string]any)["behaviors"].([]any)[0].(map[string]string)["default_url"] != button.URL {
		t.Fatal(card)
	}
	pinned := pinnedCard("board", scoreTable, "blue", button)
	if pinned["config"].(map[string]any)["width_mode"] != nil ||
		cardElements(pinned)[0].(map[string]string)["content"] != scoreTable {
		t.Fatal("ordinary reply policy leaked into pinned board", pinned)
	}
	plain := Card("title", "`ordinary code`", "blue")
	if cardElements(plain)[0].(map[string]string)["content"] != "`ordinary code`" {
		t.Fatal(plain)
	}
}

func TestMarkdownTableReplyContext21Cases(t *testing.T) {
	// ReplyCardWithContext must keep all deltas and remove pills without losing mention/time.
	var text strings.Builder
	text.WriteString("TASK_STATE: NEED_INPUT\n三行总账\n\n| `题号` | `A/L` | `Δ` | 状态 |\n| --- | --- | --- | --- |\n")
	for i := 0; i < 21; i++ {
		fmt.Fprintf(&text, "| `%d` | `1.00/0.66` | `+0.34` | S5 已测 |\n", i+1)
	}
	payload, _ := json.Marshal(text.String())
	card := ReplyCardWithContext(payload, "reply", CardContext{Owner: "owner", At: time.Now()})
	elements := cardElements(card)
	tables := nativeTables(elements)
	if len(tables) != 1 || len(tables[0]["rows"].([]any)) != 21 || tables[0]["page_size"] != 10 {
		t.Fatal(card)
	}
	if !strings.Contains(elements[0].(map[string]string)["content"], "<at id=owner>") ||
		!strings.Contains(elements[len(elements)-1].(map[string]string)["content"], "北京时间") {
		t.Fatal(card)
	}
	raw, _ := json.Marshal(card)
	if strings.Contains(string(raw), "`") || strings.Count(string(raw), `"c2":"+0.34"`) != 21 ||
		!strings.Contains(string(raw), `"display_name":"Δ"`) {
		t.Fatal(string(raw))
	}
}

func TestMarkdownTableSizeFallbackPreservesCompleteText(t *testing.T) {
	text := "| `Key` | `Value` |\n| --- | --- |\n" + strings.Repeat("| x | y |\n", 1800)
	card := Card("table", text, "blue")
	elements := cardElements(card)
	if len(nativeTables(elements)) != 0 || len(elements) != 1 ||
		elements[0].(map[string]string)["content"] != stripTableTicks(text) {
		t.Fatal("native overhead should fall back without losing rows")
	}
}

func TestMarkdownTable28KBGuard(t *testing.T) {
	for _, test := range []struct {
		name, title, text, color, image string
		buttons                         []Button
	}{
		{"unicode", "标题", strings.Repeat("正文Δ", 20000), "blue", "img", []Button{{Text: "报告", URL: "https://example.test"}}},
		{"escaped", "title", strings.Repeat("<&>\"\\", 20000), "blue", "", nil},
		{"table", "title", strings.Repeat(scoreTable+"\n", 1000), "blue", "", nil},
		{"header", strings.Repeat("大<&", 20000), "", strings.Repeat("blue", 20000), "", nil},
		{"scaffolding", "title", "body", "blue", strings.Repeat("image", 20000),
			[]Button{{Text: strings.Repeat("button", 20000), URL: strings.Repeat("url", 20000)}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			card := CardWithImage(test.title, test.text, test.color, test.image, test.buttons...)
			raw, err := json.Marshal(card)
			if err != nil || !utf8.Valid(raw) || len(raw) > replyBodyBudget || !strings.Contains(string(raw), "卡片仅显示节选") {
				t.Fatal("unbounded or silent truncation", len(raw), err)
			}
			if test.name == "unicode" && (cardElements(card)[0].(map[string]any)["tag"] != "img" ||
				cardElements(card)[len(cardElements(card))-1].(map[string]any)["tag"] != "button") {
				t.Fatal("small attachments lost unnecessarily")
			}
			again, _ := json.Marshal(CardWithImage(test.title, test.text, test.color, test.image, test.buttons...))
			if string(raw) != string(again) {
				t.Fatal("nondeterministic size fallback")
			}
		})
	}
	payload, _ := json.Marshal("TASK_STATE: NEED_INPUT\n" + strings.Repeat("<&正文", 20000))
	card := ReplyCardWithContext(payload, "reply", CardContext{Owner: "owner", At: time.Now()})
	raw, _ := json.Marshal(card)
	if len(raw) > maxReplyCardBytes || !strings.Contains(string(raw), "北京时间") {
		t.Fatal("timestamp exceeds card guard", len(raw))
	}
}
