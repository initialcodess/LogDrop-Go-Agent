package llmtext

import (
	"bytes"
	"encoding/json"
	"errors"
)

// object is a JSON object in the order it was written. Values are object, []any, string, json.Number, bool or nil.
type object []member

type member struct {
	key   string
	value any
}

func (o object) get(key string) any {
	for i := len(o) - 1; i >= 0; i-- { // the last one wins, as in encoding/json
		if o[i].key == key {
			return o[i].value
		}
	}
	return nil
}

// get returns the first of keys that value, an object, has with a value other than null.
func get(value any, keys ...string) any {
	o, ok := value.(object)
	if !ok {
		return nil
	}
	for _, key := range keys {
		if found := o.get(key); found != nil {
			return found
		}
	}
	return nil
}

func str(value any, keys ...string) string {
	text, _ := get(value, keys...).(string)
	return text
}

func list(value any) []any {
	switch v := value.(type) {
	case nil:
		return nil
	case []any:
		return v
	}
	return []any{value}
}

const maxNesting = 256

var errNesting = errors.New("too deep")

func decode(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return decodeValue(d, 0)
}

func decodeValue(d *json.Decoder, depth int) (any, error) {
	token, err := d.Token()
	if err != nil {
		return nil, err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return token, nil
	}
	if depth > maxNesting {
		return nil, errNesting
	}
	if delimiter == '[' {
		items := []any{}
		for d.More() {
			item, err := decodeValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			items = append(items, item)
		}
		_, err = d.Token()
		return items, err
	}
	o := object{}
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return nil, err
		}
		value, err := decodeValue(d, depth+1)
		if err != nil {
			return nil, err
		}
		name, _ := key.(string)
		o = append(o, member{name, value})
	}
	_, err = d.Token()
	return o, err
}

func encode(value any) string {
	var out bytes.Buffer
	write(&out, value)
	return out.String()
}

func write(out *bytes.Buffer, value any) {
	switch v := value.(type) {
	case object:
		out.WriteByte('{')
		for i, m := range v {
			if i > 0 {
				out.WriteByte(',')
			}
			write(out, m.key)
			out.WriteByte(':')
			write(out, m.value)
		}
		out.WriteByte('}')
	case []any:
		out.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				out.WriteByte(',')
			}
			write(out, item)
		}
		out.WriteByte(']')
	default:
		e := json.NewEncoder(out)
		e.SetEscapeHTML(false)
		if e.Encode(v) != nil {
			out.WriteString("null")
			return
		}
		out.Truncate(out.Len() - 1) // the encoder's newline
	}
}
