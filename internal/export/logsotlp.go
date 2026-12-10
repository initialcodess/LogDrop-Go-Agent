package export

import "github.com/initialcodess/LogDrop-Go-Agent/internal/core"

// EncodeLogs returns one OTLP ExportLogsServiceRequest for records, all with the same resource, grouped by
// instrumentation scope (the logger name) in first-seen order; field numbers of opentelemetry-proto's logs.proto.
func EncodeLogs(records []core.LogRecord, resource []core.SafeAttribute) []byte {
	encoded := make([][]byte, len(records))
	for i := range records {
		encoded[i] = logRecordMessage(&records[i]).buf
	}
	return encodeLogRequest(records, encoded, resourceMessage(resource))
}

// LogRequest is one request body (uncompressed) and the number of records in it.
type LogRequest struct {
	Body    []byte
	Records int
}

// EncodeLogRequests splits records, in order, into OTLP requests of at most maxBytes each (uncompressed); a record
// that is bigger than maxBytes on its own goes alone. With maxRequests > 0 it stops after that many requests and
// returns how many records were left out (they are not encoded).
func EncodeLogRequests(records []core.LogRecord, resource []core.SafeAttribute, maxBytes, maxRequests int) ([]LogRequest, int) {
	res := resourceMessage(resource)
	encoded := make([][]byte, 0, len(records))
	// An upper bound of the request size: every length prefix of a container counted at its widest (5 bytes).
	base := 1 + 5 + field(len(res.buf))
	var requests []LogRequest
	start, size := 0, base
	scopes := map[string]bool{}
	for i := range records {
		message := logRecordMessage(&records[i]).buf
		grow := field(len(message))
		if name := records[i].Scope; !scopes[name] {
			grow += 1 + 5 + field(field(len(name)))
		}
		if i > start && size+grow > maxBytes {
			requests = append(requests, LogRequest{encodeLogRequest(records[start:i], encoded[start:i], res), i - start})
			if maxRequests > 0 && len(requests) == maxRequests {
				return requests, len(records) - i
			}
			start, size = i, base
			clear(scopes)
			grow = field(len(message)) + 1 + 5 + field(field(len(records[i].Scope)))
		}
		encoded = append(encoded, message)
		scopes[records[i].Scope] = true
		size += grow
	}
	if start < len(records) {
		requests = append(requests, LogRequest{encodeLogRequest(records[start:], encoded[start:], res), len(records) - start})
	}
	return requests, 0
}

// field is the size of a length-delimited field (tag below 16) holding n bytes.
func field(n int) int {
	size := 2 + n
	for v := n >> 7; v > 0; v >>= 7 {
		size++
	}
	return size
}

func resourceMessage(resource []core.SafeAttribute) *writer {
	w := &writer{}
	attributes(w, 1, resource)
	return w
}

func encodeLogRequest(records []core.LogRecord, encoded [][]byte, res *writer) []byte {
	type scope struct {
		name    string
		records []int
	}
	var scopes []*scope
	index := map[string]*scope{}
	for i := range records {
		found := index[records[i].Scope]
		if found == nil {
			found = &scope{name: records[i].Scope}
			index[records[i].Scope] = found
			scopes = append(scopes, found)
		}
		found.records = append(found.records, i)
	}
	resourceLogs := &writer{}
	resourceLogs.message(1, res)
	for _, s := range scopes {
		scopeLogs := &writer{}
		scopeWriter := &writer{}
		scopeWriter.str(1, s.name)
		scopeLogs.message(1, scopeWriter)
		for _, i := range s.records {
			scopeLogs.bytes(2, encoded[i])
		}
		resourceLogs.message(2, scopeLogs)
	}
	request := &writer{}
	request.message(1, resourceLogs)
	return request.buf
}

func logRecordMessage(record *core.LogRecord) *writer {
	w := &writer{}
	w.fixed64(1, nonNegative(record.TimeUnixNano))
	w.uint(2, uint64(record.SeverityNumber))
	w.str(3, record.SeverityText)
	body := &writer{}
	body.bytes(1, []byte(record.Body))
	w.message(5, body)
	list, dropped := record.LogAttributes()
	attributes(w, 6, list)
	w.uint(7, uint64(dropped))
	if record.HasSpan {
		w.fixed32(8, uint32(record.TraceFlags))
		w.bytes(9, record.TraceID[:])
		w.bytes(10, record.SpanID[:])
	}
	w.fixed64(11, nonNegative(record.ObservedUnixNano))
	return w
}
