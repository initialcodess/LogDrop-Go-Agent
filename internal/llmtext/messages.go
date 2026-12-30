// Package llmtext holds the text of LLM calls, tools and agents: off by default (LOGDROP_LLM_CONTENT_ENABLED=true).
//
// Text never goes into a span. It is sent as OTLP log records of its own to <endpoint>/v1/llm-content, which LogDrop
// accepts only for a project that has turned it on, with the trace and span ID of its span. Requests and answers of
// OpenAI, Anthropic and Google become the messages of OpenTelemetry's semantic conventions:
//
//	[{"role": "user", "parts": [{"type": "text", "content": "..."}]}, ...]
//
// with the part types text, reasoning, tool_call, tool_call_response and blob (an image or file: its kind, never its
// data). The sender's goroutine reads, masks (with the log rules) and cuts them. The same rules as the Python agent's
// llm_content.py; the shared cases are in conformance/llm.
package llmtext

import (
	"strings"
)

// Attributes of a text record.
const (
	Input     = "gen_ai.input.messages"
	Output    = "gen_ai.output.messages"
	System    = "gen_ai.system_instructions"
	Tools     = "gen_ai.tool.definitions"
	Arguments = "gen_ai.tool.call.arguments"
	Result    = "gen_ai.tool.call.result"
	Truncated = "logdrop.llm.truncated"
)

func text(content, kind string) object {
	return object{{"type", kind}, {"content", content}}
}

func toolCall(id, name, arguments any) object {
	if raw, ok := arguments.(string); ok {
		if parsed, err := decode([]byte(raw)); err == nil {
			arguments = parsed
		}
	}
	return object{{"type", "tool_call"}, {"id", id}, {"name", name}, {"arguments", arguments}}
}

func toolAnswer(id, response any) object {
	return object{{"type", "tool_call_response"}, {"id", id}, {"response", response}}
}

// joined is a tool's answer: the text of its blocks, or the value itself.
func joined(content any) any {
	blocks, ok := content.([]any)
	if !ok {
		return content
	}
	read := parts(blocks)
	if len(read) == 0 || len(read) < len(blocks) { // data of the application, not blocks
		return blocks
	}
	found := make([]string, len(read))
	for i, part := range read {
		if found[i], ok = part.(object).get("content").(string); !ok {
			return read // an image: its kind, not its data
		}
	}
	return strings.Join(found, "\n")
}

// parts reads the content of a message of any of the three providers.
func parts(content any) []any {
	var found []any
	for _, block := range list(content) {
		if s, ok := block.(string); ok {
			found = append(found, text(s, "text"))
			continue
		}
		kind, words := str(block, "type"), get(block, "text")
		s, isText := words.(string)
		switch kind {
		case "text", "input_text", "output_text", "summary_text", "reasoning_text":
			if isText {
				as := "text"
				if kind == "reasoning_text" {
					as = "reasoning"
				}
				found = append(found, text(s, as))
			}
		case "refusal":
			found = append(found, text(str(block, "refusal"), "text"))
		case "thinking":
			found = append(found, text(str(block, "thinking"), "reasoning"))
		case "tool_use", "server_tool_use":
			found = append(found, toolCall(get(block, "id"), get(block, "name"), get(block, "input")))
		case "tool_result":
			found = append(found, toolAnswer(get(block, "tool_use_id"), joined(get(block, "content"))))
		case "": // Google
			if isText {
				as := "text"
				if thought, _ := get(block, "thought").(bool); thought {
					as = "reasoning"
				}
				found = append(found, text(s, as))
			} else if call := get(block, "functionCall", "function_call"); call != nil {
				found = append(found, toolCall(get(call, "id"), get(call, "name"), get(call, "args")))
			} else if answer := get(block, "functionResponse", "function_response"); answer != nil {
				found = append(found, toolAnswer(get(answer, "id", "name"), get(answer, "response")))
			} else if data := get(block, "inlineData", "inline_data", "fileData", "file_data"); data != nil {
				modality, _, _ := strings.Cut(str(data, "mimeType", "mime_type"), "/")
				if modality == "" {
					modality = "file"
				}
				found = append(found, blob(modality))
			}
		default:
			found = append(found, blob(strings.TrimSuffix(strings.TrimPrefix(kind, "input_"), "_url")))
		}
	}
	return found
}

func blob(modality string) object { return object{{"type", "blob"}, {"modality", modality}} }

func message(role string, parts []any) []any {
	if len(parts) == 0 {
		return nil
	}
	switch role {
	case "model":
		role = "assistant"
	case "developer":
		role = "system"
	case "":
		role = "user"
	}
	return []any{object{{"role", role}, {"parts", parts}}}
}

func onlyAnswers(parts []any) bool {
	for _, part := range parts {
		if part.(object).get("type") != "tool_call_response" {
			return false
		}
	}
	return len(parts) > 0
}

// chatMessage reads a message of OpenAI's chat completions or of Anthropic's messages.
func chatMessage(m any) []any {
	role := str(m, "role")
	if role == "tool" {
		return message("tool", []any{toolAnswer(get(m, "tool_call_id"), joined(get(m, "content")))})
	}
	var found []any
	if reasoning := str(m, "reasoning_content", "reasoning"); reasoning != "" { // vLLM and DeepSeek
		found = append(found, text(reasoning, "reasoning"))
	}
	found = append(found, parts(get(m, "content"))...)
	for _, call := range list(get(m, "tool_calls")) {
		function := get(call, "function")
		found = append(found, toolCall(get(call, "id"), get(function, "name"), get(function, "arguments")))
	}
	if onlyAnswers(found) {
		role = "tool" // Anthropic sends tool results as the user
	}
	return message(role, found)
}

func newest(items []any) []any { return items[max(0, len(items)-maxMessages):] }

// responseItems reads the input or output items of OpenAI's Responses API.
func responseItems(items any) []any {
	if s, ok := items.(string); ok {
		return message("user", []any{text(s, "text")})
	}
	var found []any
	for _, item := range newest(list(items)) {
		switch kind := str(item, "type"); kind {
		case "function_call", "custom_tool_call", "mcp_call":
			found = append(found, message("assistant", []any{
				toolCall(get(item, "call_id", "id"), get(item, "name"), get(item, "arguments", "input"))})...)
		case "function_call_output", "custom_tool_call_output":
			found = append(found, message("tool", []any{toolAnswer(get(item, "call_id"), joined(get(item, "output")))})...)
		case "reasoning":
			var thoughts []any
			for _, part := range append(parts(get(item, "summary")), parts(get(item, "content"))...) {
				if content, ok := part.(object).get("content").(string); ok {
					thoughts = append(thoughts, text(content, "reasoning"))
				}
			}
			found = append(found, message("assistant", thoughts)...)
		default:
			if s, ok := item.(string); ok {
				found = append(found, message("user", []any{text(s, "text")})...)
			} else if role := str(item, "role"); role != "" {
				found = append(found, message(role, parts(get(item, "content")))...)
			}
		}
	}
	return found
}

func toolDefinitions(tools any) []any {
	var found []any
	given := list(tools)
	for _, tool := range given[:min(len(given), maxItems)] {
		declared := get(tool, "functionDeclarations", "function_declarations")
		if declared == nil {
			if declared = get(tool, "function"); declared == nil {
				declared = tool
			}
		}
		for _, item := range list(declared) {
			name := str(item, "name", "type")
			if name == "" {
				continue
			}
			var parameters any
			for _, key := range []string{"parameters", "input_schema", "parametersJsonSchema", "parameters_json_schema"} {
				if schema, ok := get(item, key).(object); ok {
					parameters = schema
					break
				}
			}
			found = append(found, object{{"name", name}, {"description", get(item, "description")}, {"parameters", parameters}})
		}
	}
	return found
}

func onlyStrings(values any) []any {
	var found []any
	for _, value := range list(values) {
		if s, ok := value.(string); ok {
			found = append(found, s)
		}
	}
	return found
}

// request reads the text of a request.
func request(operation string, body any) []member {
	system := get(body, "instructions", "system", "systemInstruction", "system_instruction")
	if inner := get(system, "parts"); inner != nil {
		system = inner
	}
	var messages []any
	switch {
	case operation == "embeddings":
		messages = message("user", parts(onlyStrings(get(body, "input"))))
	case get(body, "messages") != nil:
		for _, item := range newest(list(get(body, "messages"))) {
			messages = append(messages, chatMessage(item)...)
		}
	case get(body, "contents") != nil:
		for _, item := range newest(list(get(body, "contents"))) {
			found := parts(get(item, "parts"))
			role := str(item, "role")
			if onlyAnswers(found) {
				role = "tool"
			}
			messages = append(messages, message(role, found)...)
		}
	case get(body, "input") != nil:
		messages = responseItems(get(body, "input"))
	default:
		messages = message("user", parts(onlyStrings(get(body, "prompt"))))
	}
	return []member{{System, parts(system)}, {Tools, toolDefinitions(get(body, "tools"))}, {Input, messages}}
}

// answer collects an answer's messages from a whole response or from the events of a stream.
type answer struct {
	messages []any
	blocks   []*block // parts still growing, in the order they started
	index    map[string]*block
	size     int
}

type block struct {
	kind     string
	id, name any
	grown    strings.Builder
	part     any // a part that came whole
}

const answerBytes = 2 * outputBytes // what is kept of a stream's text; the rest is cut anyway

func (a *answer) at(key, kind string) *block {
	b := a.index[key]
	if b == nil {
		b = &block{kind: kind}
		if a.index == nil {
			a.index = map[string]*block{}
		}
		a.index[key] = b
		a.blocks = append(a.blocks, b)
	}
	return b
}

func (a *answer) grow(key, kind, more string) {
	if more == "" || a.size > answerBytes {
		return
	}
	a.size += len(more)
	a.at(key, kind).grown.WriteString(more)
}

func (a *answer) tool(key string, id, name, arguments any) {
	if len(a.blocks) > maxMessages {
		return
	}
	b := a.at(key, "tool_call")
	if s, _ := b.id.(string); s == "" {
		b.id = id
	}
	if s, _ := b.name.(string); s == "" {
		b.name = name
	}
	if s, ok := arguments.(string); ok && a.size <= answerBytes {
		a.size += len(s)
		b.grown.WriteString(s)
	}
}

func (a *answer) observe(item any) {
	kind := str(item, "type")
	switch kind {
	case "response.completed", "response.incomplete", "response.failed":
		item, kind = get(item, "response"), "response"
	}
	index := encode(get(item, "index"))
	switch {
	case get(item, "choices") != nil:
		for _, choice := range list(get(item, "choices")) {
			a.choice(choice)
		}
	case get(item, "output") != nil && (kind == "" || kind == "response"):
		a.messages = append(a.messages, responseItems(get(item, "output"))...)
	case kind == "message":
		a.messages = append(a.messages, message("assistant", parts(get(item, "content")))...)
	case kind == "content_block_start":
		started := get(item, "content_block")
		if t := str(started, "type"); t == "tool_use" || t == "server_tool_use" {
			a.tool(index, get(started, "id"), get(started, "name"), nil)
		}
	case kind == "content_block_delta":
		delta := get(item, "delta")
		a.grow(index, "text", str(delta, "text"))
		a.grow(index, "reasoning", str(delta, "thinking"))
		if more := get(delta, "partial_json"); more != nil {
			a.tool(index, nil, nil, more)
		}
	case get(item, "candidates") != nil:
		for _, candidate := range list(get(item, "candidates")) {
			index := encode(get(candidate, "index"))
			for _, part := range parts(get(get(candidate, "content"), "parts")) {
				o := part.(object)
				if content, ok := o.get("content").(string); ok {
					kind, _ := o.get("type").(string)
					a.grow(index+kind, kind, content)
				} else if len(a.blocks) <= maxMessages {
					a.blocks = append(a.blocks, &block{part: part})
				}
			}
		}
	}
}

func (a *answer) choice(choice any) {
	index := encode(get(choice, "index"))
	if delta := get(choice, "delta"); delta != nil {
		a.grow(index+"reasoning", "reasoning", str(delta, "reasoning_content", "reasoning"))
		content := str(delta, "content")
		if content == "" {
			content = str(delta, "refusal")
		}
		a.grow(index+"text", "text", content)
		for _, call := range list(get(delta, "tool_calls")) {
			function := get(call, "function")
			a.tool(index+"tool"+encode(get(call, "index")), get(call, "id"), get(function, "name"), get(function, "arguments"))
		}
	} else if whole := get(choice, "message"); whole != nil {
		a.messages = append(a.messages, chatMessage(whole)...)
	} else {
		a.grow(index+"text", "text", str(choice, "text"))
	}
}

func (a *answer) read() []any {
	var found []any
	for _, b := range a.blocks {
		switch {
		case b.part != nil:
			found = append(found, b.part)
		case b.kind == "tool_call":
			var arguments any
			if b.grown.Len() > 0 {
				arguments = b.grown.String()
			}
			found = append(found, toolCall(b.id, b.name, arguments))
		default:
			found = append(found, text(b.grown.String(), b.kind))
		}
	}
	return append(a.messages, message("assistant", found)...)
}
