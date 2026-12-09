package export

import "github.com/initialcodess/LogDrop-Go-Agent/internal/core"

// EncodeLogs returns one OTLP ExportLogsServiceRequest for records, all with the same resource, grouped by
// instrumentation scope (the logger name) in first-seen order; field numbers of opentelemetry-proto's logs.proto.
func EncodeLogs(records []core.LogRecord, resource []core.SafeAttribute) []byte {
	type scope struct {
		name    string
		records []*core.LogRecord
	}
	var scopes []*scope
	index := map[string]*scope{}
	for i := range records {
		record := &records[i]
		found := index[record.Scope]
		if found == nil {
			found = &scope{name: record.Scope}
			index[record.Scope] = found
			scopes = append(scopes, found)
		}
		found.records = append(found.records, record)
	}
	resourceLogs := &writer{}
	resourceWriter := &writer{}
	attributes(resourceWriter, 1, resource)
	resourceLogs.message(1, resourceWriter)
	for _, s := range scopes {
		scopeLogs := &writer{}
		scopeWriter := &writer{}
		scopeWriter.str(1, s.name)
		scopeLogs.message(1, scopeWriter)
		for _, record := range s.records {
			scopeLogs.message(2, logRecordMessage(record))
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
