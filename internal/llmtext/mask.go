package llmtext

import (
	"encoding/json"
	"strings"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
)

// Limits in UTF-8 bytes of one attribute's JSON. The oldest messages go first: the newest are what the call was about.
const (
	inputBytes  = 65_536
	outputBytes = 32_768
	otherBytes  = 16_384 // instructions, definitions, arguments
	textBytes   = 16_384
	maxMessages = 200
	maxItems    = 100
	maxDepth    = 8
)

var limits = map[string]int{Input: inputBytes, Output: outputBytes, System: otherBytes, Tools: otherBytes,
	Arguments: otherBytes, Result: outputBytes}

// cut masks and shortens the values of one record, and remembers whether it shortened any.
type cut struct{ happened bool }

func (c *cut) value(value any, depth int) any {
	switch v := value.(type) {
	case string:
		safe := core.MaskText(v, textBytes)
		c.happened = c.happened || strings.HasSuffix(safe, core.TruncationSuffix)
		return safe
	case json.Number: // a bare number can be a card or a phone number as well as a text can
		if masked := core.MaskLog(v.String()); masked != v.String() {
			return masked
		}
		return v
	case nil, bool:
		return v
	}
	if depth >= maxDepth {
		c.happened = true
		return "…"
	}
	if o, ok := value.(object); ok {
		c.happened = c.happened || len(o) > maxItems
		safe := make(object, 0, min(len(o), maxItems))
		for _, m := range o[:min(len(o), maxItems)] {
			item := m.value
			if core.IsSecretLogAttributeKey(m.key) && isScalar(item) {
				item = "<secret>"
			} else {
				item = c.value(item, depth+1)
			}
			safe = append(safe, member{core.MaskText(m.key, core.LogAttributeValueBytes), item})
		}
		return safe
	}
	items := list(value)
	c.happened = c.happened || len(items) > maxMessages
	safe := make([]any, 0, min(len(items), maxMessages))
	for _, item := range items[:min(len(items), maxMessages)] {
		safe = append(safe, c.value(item, depth+1))
	}
	return safe
}

func isScalar(value any) bool {
	switch value.(type) {
	case string, json.Number, bool:
		return true
	}
	return false
}

func (c *cut) encode(key string, value any) string {
	limit := limits[key]
	safe := c.value(value, 0)
	if s, ok := safe.(string); ok {
		if len(s) > limit {
			c.happened = true
		}
		return core.TruncateUTF8(s, limit)
	}
	out := encode(safe)
	items, _ := safe.([]any)
	for len(out) > limit && len(items) > 1 {
		c.happened = true
		drop := 1 // halves only while far too long, so that as many of the newest messages stay as possible
		if len(out) > limit*2 {
			drop = len(items) / 2
		}
		if key == Input || key == Output {
			items = items[drop:]
		} else {
			items = items[:len(items)-drop]
		}
		out = encode(items)
	}
	if len(out) <= limit {
		return out
	}
	c.happened = true
	switch {
	case key == Tools:
		return "[]"
	case (key == Input || key == Output || key == System) && len(items) > 0:
		// One message far over the limit: its readable text, cut again. Escaping can grow it, hence the third.
		content := items
		if key != System {
			content, _ = get(items[0], "parts").([]any)
		}
		readable := make([]string, len(content))
		for i, part := range content {
			if s, ok := get(part, "content").(string); ok {
				readable[i] = s
			} else {
				readable[i] = encode(part)
			}
		}
		kept := []any{text(core.TruncateUTF8(strings.Join(readable, "\n"), limit/3), "text")}
		if key != System {
			kept = []any{object{{"role", get(items[0], "role")}, {"parts", kept}}}
		}
		if out = encode(kept); len(out) <= limit {
			return out
		}
		return "[]"
	}
	return core.TruncateUTF8(out, limit)
}

// attributes returns the masked attributes of a record; nil when it has no text.
func attributes(content []member, shortened bool) []core.SafeAttribute {
	c := cut{happened: shortened}
	var found []core.SafeAttribute
	for _, m := range content {
		if items, isList := m.value.([]any); m.value == nil || m.value == "" || isList && len(items) == 0 {
			continue
		}
		found = append(found, core.SafeAttribute{Key: m.key, Value: c.encode(m.key, m.value)})
	}
	if found != nil && c.happened {
		found = append(found, core.SafeAttribute{Key: Truncated, Value: true})
	}
	return found
}
