package observe

import "time"

// Who names the device behind a request, in the field names every log line
// about a request shares, so one grep by device finds all of them.
type Who struct {
	// Subject is the token's sub claim.
	Subject string
	// Device identifies the device; DeviceSource says where it came from:
	// "token" (the configured deviceClaim, signed) or "header"
	// (Since-Device, as the app reported).
	Device       string
	DeviceSource string
}

// Attrs returns the identity as log fields. A request with no device has
// no device fields.
func (w Who) Attrs() []any {
	var a []any
	if w.Subject != "" {
		a = append(a, "sub", w.Subject)
	}
	if w.Device != "" {
		a = append(a, "device", w.Device, "device_source", w.DeviceSource)
	}
	return a
}

// Request is what one sync request did, for its log line. Counts only:
// never a row value, a key, or a scope value.
type Request struct {
	Who
	// Scopes is how many scope values the token carries.
	Scopes int
	// Protocol is the protocol version the client speaks.
	Protocol string
	// Bytes is the size of the response body as sent (compressed when the
	// client accepted compression).
	Bytes int
	// Status is the HTTP status code.
	Status int
	// Duration is how long the request took.
	Duration time.Duration

	// FromPosition and ToPosition are the change feed positions of the
	// cursor the device sent and the cursor it got back. FromPosition is
	// "start" for a first sync. Pull and check only.
	FromPosition string
	ToPosition   string

	// Rows is the rows in a pull page, or the changes in a push.
	Rows int
	// Tables is how many tables a pull page carries rows of.
	Tables int
	// PagesLeft is how many pages remain, when the engine knows. It knows
	// only on the first page of a first sync, as an estimate; nil otherwise.
	PagesLeft *int

	// Applied, Rejected and Conflict count a push's results.
	Applied  int
	Rejected int
	Conflict int
}

// SetLogChecks makes the check line an info line. By default it is a debug
// line: a device checks every few seconds.
func (o *Observer) SetLogChecks(on bool) {
	if o == nil {
		return
	}
	o.logChecks = on
}

// Pull logs one pull page and counts its rows and bytes. Bytes are
// counted for successful pages only.
func (o *Observer) Pull(r Request) {
	if o == nil {
		return
	}
	if r.Status >= 200 && r.Status < 300 {
		o.metrics.Add("since_pull_rows_total", float64(r.Rows))
		o.metrics.Add("since_pull_bytes_total", float64(r.Bytes))
	}
	attrs := r.Attrs()
	attrs = append(attrs, "scopes", r.Scopes, "from_position", r.FromPosition, "to_position", r.ToPosition,
		"rows", r.Rows, "tables", r.Tables, "bytes", r.Bytes)
	if r.PagesLeft != nil {
		attrs = append(attrs, "pages_left", *r.PagesLeft)
	}
	attrs = append(attrs, "protocol", r.Protocol, "duration_ms", r.Duration.Milliseconds(), "status", r.Status)
	o.log.Info("pull", attrs...)
}

// PushRequest logs one push request and counts its rows by result. The lines for
// rejected and conflicting changes are Push's.
func (o *Observer) PushRequest(r Request) {
	if o == nil {
		return
	}
	o.metrics.Add("since_push_rows_total", float64(r.Applied), "status", "applied")
	o.metrics.Add("since_push_rows_total", float64(r.Rejected), "status", "rejected")
	o.metrics.Add("since_push_rows_total", float64(r.Conflict), "status", "conflict")
	attrs := r.Attrs()
	attrs = append(attrs, "rows", r.Rows, "applied", r.Applied, "rejected", r.Rejected, "conflict", r.Conflict,
		"bytes", r.Bytes, "duration_ms", r.Duration.Milliseconds(), "status", r.Status)
	o.log.Info("push", attrs...)
}

// Check logs one check, at debug level unless SetLogChecks(true).
func (o *Observer) Check(r Request) {
	if o == nil {
		return
	}
	attrs := r.Attrs()
	attrs = append(attrs, "scopes", r.Scopes, "from_position", r.FromPosition, "to_position", r.ToPosition,
		"bytes", r.Bytes, "protocol", r.Protocol, "duration_ms", r.Duration.Milliseconds(), "status", r.Status)
	if o.logChecks {
		o.log.Info("check", attrs...)
	} else {
		o.log.Debug("check", attrs...)
	}
}
