package mongodb

// Bookkeeping documents keep the JSON shapes of internal/changes, stored as
// BSON (docs/design/mongodb.md 2.2). Times the fence compares with $$NOW
// (lease.expires, generation.at) are BSON dates; Get gives them back as
// RFC 3339 UTC text, so the database-neutral code reads the documented
// JSON on both engines.

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/changes"
)

// timeLayout is how a stored date reads in a bookkeeping document's JSON:
// RFC 3339 in UTC with the milliseconds a BSON date holds.
const timeLayout = "2006-01-02T15:04:05.000Z"

// dataJSON renders the data of a bookkeeping document as JSON, in the
// spacing Postgres gives jsonb ({"n": 7}). A missing data field reads as {}.
func dataJSON(data bson.Raw) json.RawMessage {
	if len(data) == 0 {
		return json.RawMessage(`{}`)
	}
	var b bytes.Buffer
	writeJSONDoc(&b, data)
	return json.RawMessage(b.Bytes())
}

func writeJSONDoc(b *bytes.Buffer, d bson.Raw) {
	elems, _ := d.Elements()
	b.WriteByte('{')
	for i, e := range elems {
		if i > 0 {
			b.WriteString(", ")
		}
		k, _ := json.Marshal(e.Key())
		b.Write(k)
		b.WriteString(": ")
		writeJSONValue(b, e.Value())
	}
	b.WriteByte('}')
}

func writeJSONValue(b *bytes.Buffer, v bson.RawValue) {
	switch v.Type {
	case bson.TypeString:
		s, _ := json.Marshal(v.StringValue())
		b.Write(s)
	case bson.TypeInt32:
		b.WriteString(strconv.FormatInt(int64(v.Int32()), 10))
	case bson.TypeInt64:
		b.WriteString(strconv.FormatInt(v.Int64(), 10))
	case bson.TypeDouble:
		f := v.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			s, _ := json.Marshal(strconv.FormatFloat(f, 'g', -1, 64))
			b.Write(s)
			return
		}
		s, _ := json.Marshal(f)
		b.Write(s)
	case bson.TypeBoolean:
		b.WriteString(strconv.FormatBool(v.Boolean()))
	case bson.TypeNull, bson.TypeUndefined:
		b.WriteString("null")
	case bson.TypeDateTime:
		s, _ := json.Marshal(v.Time().UTC().Format(timeLayout))
		b.Write(s)
	case bson.TypeTimestamp:
		t, i := v.Timestamp()
		fmt.Fprintf(b, `{"t": %d, "i": %d}`, t, i)
	case bson.TypeEmbeddedDocument:
		writeJSONDoc(b, v.Document())
	case bson.TypeArray:
		vals, _ := v.Array().Values()
		b.WriteByte('[')
		for i, x := range vals {
			if i > 0 {
				b.WriteString(", ")
			}
			writeJSONValue(b, x)
		}
		b.WriteByte(']')
	default:
		s, _ := json.Marshal(v.String())
		b.Write(s)
	}
}

// jsonData turns the JSON object of a bookkeeping document into BSON,
// keeping the key order: integers that fit become int64, other numbers
// double.
func jsonData(data []byte) (bson.D, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	v, err := jsonValue(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("trailing data after the JSON object")
	}
	d, ok := v.(bson.D)
	if !ok {
		return nil, errors.New("not a JSON object")
	}
	return d, nil
}

func jsonValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			d := bson.D{}
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return nil, err
				}
				k, _ := kt.(string)
				v, err := jsonValue(dec)
				if err != nil {
					return nil, err
				}
				d = append(d, bson.E{Key: k, Value: v})
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			return d, nil
		case '[':
			a := bson.A{}
			for dec.More() {
				v, err := jsonValue(dec)
				if err != nil {
					return nil, err
				}
				a = append(a, v)
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			return a, nil
		}
		return nil, fmt.Errorf("unexpected %v", t)
	case json.Number:
		if n, err := strconv.ParseInt(t.String(), 10, 64); err == nil {
			return n, nil
		}
		return t.Float64()
	default:
		return t, nil // string, bool, nil
	}
}

// bookkeepingData is jsonData for the document doc, with the times of the
// lease and generation documents stored as dates, as the store writes
// them. It is how a bookkeeping document set by hand (an operator, a
// test) gets the stored form.
func bookkeepingData(doc string, data []byte) (bson.D, error) {
	d, err := jsonData(data)
	if err != nil {
		return nil, err
	}
	field := ""
	switch {
	case doc == changes.DocLease:
		field = "expires"
	case strings.HasPrefix(doc, changes.GenerationPrefix):
		field = "at"
	}
	for i, e := range d {
		if s, ok := e.Value.(string); ok && e.Key == field {
			t, err := time.Parse(time.RFC3339Nano, s)
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", doc, field, err)
			}
			d[i].Value = bson.NewDateTimeFromTime(t)
		}
	}
	return d, nil
}

// feedPositionData is the feed position document of a resume token: the
// token's _data and the cluster time it begins with. The _data of a
// change stream token is a KeyString whose first value is the cluster
// time: the type byte 0x82 (Timestamp), then the seconds and the
// increment, four bytes each, big-endian.
func feedPositionData(token string) (bson.D, error) {
	raw, err := hex.DecodeString(token)
	if err != nil || len(raw) < 9 || raw[0] != 0x82 {
		return nil, fmt.Errorf("changes: feed position %q is not a change stream resume token", token)
	}
	t := int64(raw[1])<<24 | int64(raw[2])<<16 | int64(raw[3])<<8 | int64(raw[4])
	i := int64(raw[5])<<24 | int64(raw[6])<<16 | int64(raw[7])<<8 | int64(raw[8])
	return bson.D{{Key: "token", Value: token}, {Key: "at", Value: bson.D{{Key: "t", Value: t}, {Key: "i", Value: i}}}}, nil
}

// asInt64 reads an integer stored as int32, int64 or an integral double.
func asInt64(v bson.RawValue) (int64, bool) {
	switch v.Type {
	case bson.TypeInt32:
		return int64(v.Int32()), true
	case bson.TypeInt64:
		return v.Int64(), true
	case bson.TypeDouble:
		f := v.Double()
		if f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			return int64(f), true
		}
	}
	return 0, false
}
