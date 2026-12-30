package llmtext

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"go.opentelemetry.io/otel/trace"
)

// built returns the attributes the sender would send.
func built(content ...member) map[string]any {
	found := map[string]any{}
	for _, a := range attributes(content, false) {
		found[a.Key] = a.Value
	}
	return found
}

func parse(t *testing.T, raw any) any {
	t.Helper()
	var value any
	if err := json.Unmarshal([]byte(raw.(string)), &value); err != nil {
		t.Fatalf("%v in %.200s", err, raw)
	}
	return value
}

func jsonOf(t *testing.T, raw string) any {
	t.Helper()
	value, err := decode([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func ask(content string) object { return message("user", []any{text(content, "text")})[0].(object) }

func TestLimitsAreTheSharedOnes(t *testing.T) {
	var file struct{ Limits map[string]int }
	raw, err := os.ReadFile("../../conformance/llm/llm-calls.json")
	if err != nil || json.Unmarshal(raw, &file) != nil {
		t.Fatal(err)
	}
	want := map[string]int{"text": textBytes, "messages": maxMessages, "items": maxItems, "depth": maxDepth}
	for key, limit := range limits {
		want[key] = limit
	}
	if !reflect.DeepEqual(file.Limits, want) {
		t.Errorf("limits %v, shared %v", want, file.Limits)
	}
}

func TestEveryTextIsMasked(t *testing.T) {
	found := built(member{Arguments, jsonOf(t, `{"password":"hunter2","pin_token":123456,"card":4111111111111111,"ada@example.com":1,"nested":[{"to":"ada@example.com"}]}`)},
		member{Result, "Bearer abcdefghijkl"})
	for _, secret := range []string{"ada@", "4111", "hunter2", "123456", "abcdefghijkl"} {
		if strings.Contains(fmt.Sprint(found), secret) {
			t.Errorf("%s in %v", secret, found)
		}
	}
}

func TestNewestMessagesStay(t *testing.T) {
	var messages []any
	for i := range 60 {
		messages = append(messages, ask(fmt.Sprint(i, " ", strings.Repeat("ş", 3000))))
	}
	found := built(member{Input, messages})
	kept := parse(t, found[Input]).([]any)
	last := fmt.Sprint(kept[len(kept)-1])
	if !strings.Contains(last, "content:59 ") || len(kept) >= 60 || len(found[Input].(string)) > inputBytes || found[Truncated] != true {
		t.Errorf("%d messages, %d bytes, %.60s", len(kept), len(found[Input].(string)), last)
	}
	// Every value stays inside its limit, whatever its shape, and is valid JSON where JSON is expected.
	quotes := strings.Repeat(`"\`, 30_000)
	for key, limit := range limits {
		for _, value := range []any{[]any{ask(quotes)}, []any{ask(quotes), ask(quotes)}, []any{text(quotes, "text")}, quotes,
			object{{"a", quotes}, {"b", quotes}, {"c", quotes}, {"d", quotes}}} {
			raw := built(member{key, value})[key].(string)
			if len(raw) > limit {
				t.Errorf("%s: %d bytes", key, len(raw))
			}
			if _, isList := value.([]any); isList && key != Arguments && key != Result && !json.Valid([]byte(raw)) {
				t.Errorf("%s: no JSON", key)
			}
		}
	}
}

func TestDeepAndLargeValuesAreCut(t *testing.T) {
	deep := jsonOf(t, strings.Repeat(`[`, 40)+strings.Repeat(`]`, 40))
	found := built(member{Arguments, deep})
	if !strings.Contains(found[Arguments].(string), "…") || found[Truncated] != true {
		t.Errorf("deep %v", found)
	}
	if _, err := decode([]byte(strings.Repeat(`[`, 100_000))); err == nil {
		t.Error("endless nesting")
	}
	var many object
	for i := range 150 {
		many = append(many, member{fmt.Sprint("k", i), "v"})
	}
	if parsed := parse(t, built(member{Arguments, many})[Arguments]).(map[string]any); len(parsed) != maxItems || parsed["k99"] != "v" {
		t.Errorf("%d members", len(parsed))
	}
}

func TestImagesNeverLeave(t *testing.T) {
	messages := chatMessage(jsonOf(t, `{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[
		{"type":"text","text":"see"},{"type":"image","source":{"type":"base64","data":"AAAA"}}]}]}`))
	raw := encode(messages)
	if strings.Contains(raw, "AAAA") || !strings.Contains(raw, `{"type":"blob","modality":"image"}`) || !strings.Contains(raw, "see") {
		t.Error(raw)
	}
}

func TestBrokenBodiesAreNoText(t *testing.T) {
	for _, raw := range []string{``, `{`, `[]`, `null`, `"x"`, `{"messages":7,"tools":"x","system":[[1]]}`, `{"messages":[null,{"content":[null,7,{"type":7}],"tool_calls":[7]}]}`,
		`{"choices":[null,{"delta":7},{"message":7}]}`, `{"candidates":[{"content":{"parts":[7,null,{}]}}]}`, `{"contents":["x",7,null]}`} {
		value, err := decode([]byte(raw))
		if err != nil {
			continue
		}
		for _, operation := range []string{"chat", "embeddings", "generate_content"} {
			var a answer
			a.observe(value)
			attributes(append(request(operation, value), member{Output, a.read()}), false)
		}
	}
}

type loud struct{}

func (loud) MarshalJSON() ([]byte, error) { panic("application") }

func TestValues(t *testing.T) {
	given := map[string]any{"id": 1}
	value := ValueOf(given)
	given["id"] = 2
	for _, c := range []struct {
		value Value
		want  string
	}{{value, `{"id":1}`}, {ValueOf(`{"token":"abc"}`), `{"token":"<secret>"}`}, {ValueOf("plain"), "plain"},
		{ValueOf(json.RawMessage(`[1]`)), `[1]`}, {ValueOf([]byte("x")), "x"}, {ValueOf(fmt.Errorf("no")), "no"},
		{ValueOf(12.5), "12.5"}, {ValueOf(func() {}), "func()"}} {
		if got := built(member{Result, c.value.content()})[Result]; fmt.Sprint(got) != c.want {
			t.Errorf("%v, want %s", got, c.want)
		}
	}
	if ValueOf(loud{}).set || ValueOf(nil).set {
		t.Error("nothing to keep")
	}
	if huge := ValueOf(strings.Repeat("a", maxValue+5)); len(huge.text) != maxValue {
		t.Error("unbounded")
	}
}

func TestNoRecorder(t *testing.T) {
	var none *Recorder
	none.record(trace.SpanContext{}, 0, func() []core.SafeAttribute { t.Error("built"); return nil })
	if Current() != nil {
		t.Error("text is on")
	}
}
