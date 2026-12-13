package sqlserver

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"testing"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/since-sync/since/internal/connector"
)

type errVector struct {
	Name         string   `json:"name"`
	Kind         string   `json:"kind"`
	Number       int32    `json:"number"`
	State        uint8    `json:"state"`
	Class        uint8    `json:"class"`
	Message      string   `json:"message"`
	ProcName     string   `json:"procName"`
	SQLState     string   `json:"sqlstate"`
	Result       string   `json:"result"`
	Constraint   string   `json:"constraint"`
	DeviceHas    []string `json:"deviceHas"`
	DeviceHasNot []string `json:"deviceHasNot"`
	LogHas       []string `json:"logHas"`
	LogHasNot    []string `json:"logHasNot"`
}

// driverError builds the error the driver returns for a vector.
func (v errVector) driverError(t *testing.T) error {
	t.Helper()
	switch v.Kind {
	case "mssql":
		e := mssql.Error{Number: v.Number, State: v.State, Class: v.Class, Message: v.Message, ProcName: v.ProcName}
		e.All = []mssql.Error{e}
		return e
	case "network":
		return &net.OpError{Op: "read", Net: "tcp", Err: errors.New(v.Message)}
	case "eof":
		return fmt.Errorf("reading the response: %w", io.EOF)
	case "badconn":
		return driver.ErrBadConn
	case "deadline":
		return fmt.Errorf("mssql: %w", context.DeadlineExceeded)
	case "canceled":
		return fmt.Errorf("mssql: %w", context.Canceled)
	}
	t.Fatalf("unknown kind %q", v.Kind)
	return nil
}

// TestClassifyVectors pins the mapping of design 8.5 by
// testdata/errors.json.
func TestClassifyVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/errors.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []errVector `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Vectors) < 30 {
		t.Fatalf("only %d vectors", len(file.Vectors))
	}
	for _, v := range file.Vectors {
		t.Run(v.Name, func(t *testing.T) {
			got := classify(v.driverError(t))
			var s interface{ SQLState() string }
			if !errors.As(got, &s) {
				t.Fatalf("classify gave %T, which carries no SQLState", got)
			}
			if s.SQLState() != v.SQLState {
				t.Errorf("SQLState = %q, want %q", s.SQLState(), v.SQLState)
			}
			var (
				ce *connector.ConstraintError
				pe *connector.PermissionError
				po *connector.PolicyError
			)
			result := "none"
			device := ""
			logText := got.Error()
			switch {
			case errors.As(got, &ce):
				result, device = "constraint", ce.Detail
				logText += " " + ce.LogDetail
				if v.Constraint != "" && ce.Constraint != v.Constraint {
					t.Errorf("constraint = %q, want %q", ce.Constraint, v.Constraint)
				}
			case errors.As(got, &pe):
				result, device = "permission", pe.Detail
			case errors.As(got, &po):
				result, device = "policy", po.Detail
			}
			if result != v.Result {
				t.Errorf("result = %s, want %s", result, v.Result)
			}
			for _, s := range v.DeviceHas {
				if !strings.Contains(device, s) {
					t.Errorf("device detail %q lacks %q", device, s)
				}
			}
			for _, s := range v.DeviceHasNot {
				if strings.Contains(device, s) {
					t.Errorf("device detail %q has %q", device, s)
				}
			}
			for _, s := range v.LogHas {
				if !strings.Contains(logText, s) {
					t.Errorf("log text %q lacks %q", logText, s)
				}
			}
			for _, s := range v.LogHasNot {
				if strings.Contains(logText, s) {
					t.Errorf("log text %q has %q", logText, s)
				}
			}
		})
	}
	if classify(nil) != nil {
		t.Error("classify(nil) is not nil")
	}
}

func TestRedactMessage(t *testing.T) {
	for in, want := range map[string]string{
		"Conversion failed when converting the varchar value 'it''s' to data type int.": "Conversion failed when converting the varchar value '…' to data type int.",
		"The duplicate key value is (a, 7).":                                            "The duplicate key value is (…).",
		"Truncated value: 'abc'.":                                                       "Truncated value: '…'.",
		"Invalid object name 'dbo.orders'.":                                             "Invalid object name 'dbo.orders'.",
	} {
		if got := redactMessage(in); got != want {
			t.Errorf("redactMessage(%q) = %q, want %q", in, got, want)
		}
	}
}
