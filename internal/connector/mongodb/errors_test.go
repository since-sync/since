package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/since-sync/since/internal/connector"
)

type errVector struct {
	Name         string   `json:"name"`
	Kind         string   `json:"kind"`
	Code         int      `json:"code"`
	CodeName     string   `json:"codeName"`
	Message      string   `json:"message"`
	Labels       []string `json:"labels"`
	ErrInfo      string   `json:"errInfo"`
	SQLState     string   `json:"sqlstate"`
	Class        string   `json:"class"`
	Constraint   string   `json:"constraint"`
	DeviceHas    []string `json:"deviceHas"`
	DeviceHasNot []string `json:"deviceHasNot"`
	LogHas       []string `json:"logHas"`
	LogHasNot    []string `json:"logHasNot"`
}

// driverError builds the error the driver returns for a vector.
func (v errVector) driverError(t *testing.T) error {
	t.Helper()
	var info bson.Raw
	if v.ErrInfo != "" {
		var d bson.D
		if err := bson.UnmarshalExtJSON([]byte(v.ErrInfo), false, &d); err != nil {
			t.Fatal(err)
		}
		b, err := bson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		info = b
	}
	switch v.Kind {
	case "command":
		return mongo.CommandError{Code: int32(v.Code), Name: v.CodeName, Message: v.Message, Labels: v.Labels}
	case "write":
		return mongo.WriteException{Labels: v.Labels, WriteErrors: mongo.WriteErrors{{Code: v.Code, Message: v.Message, Details: info}}}
	case "bulk":
		return mongo.BulkWriteException{Labels: v.Labels, WriteErrors: []mongo.BulkWriteError{{WriteError: mongo.WriteError{Code: v.Code, Message: v.Message, Details: info}}}}
	case "network":
		return mongo.CommandError{Labels: v.Labels, Message: v.Message, Wrapped: errors.New(v.Message)}
	case "serverSelection":
		return fmt.Errorf("sending: %w", topology.ServerSelectionError{Wrapped: errors.New(v.Message)})
	case "deadline":
		return mongo.CommandError{Labels: v.Labels, Message: v.Message, Wrapped: context.DeadlineExceeded}
	case "canceled":
		return fmt.Errorf("%s: %w", v.Message, context.Canceled)
	}
	t.Fatalf("unknown kind %q", v.Kind)
	return nil
}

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
	if len(file.Vectors) < 25 {
		t.Fatalf("only %d vectors", len(file.Vectors))
	}
	for _, v := range file.Vectors {
		t.Run(v.Name, func(t *testing.T) {
			got := classify(v.driverError(t))
			if got == nil {
				t.Fatal("classify returned nil")
			}
			var s interface{ SQLState() string }
			if !errors.As(got, &s) {
				t.Fatal("no SQLState method")
			}
			if s.SQLState() != v.SQLState {
				t.Errorf("SQLState = %q, want %q", s.SQLState(), v.SQLState)
			}
			var ce *connector.ConstraintError
			var pe *connector.PermissionError
			class := "none"
			switch {
			case errors.As(got, &ce):
				class = "constraint"
			case errors.As(got, &pe):
				class = "permission"
			}
			if class != v.Class {
				t.Fatalf("class = %s, want %s (%v)", class, v.Class, got)
			}
			if ce != nil {
				if ce.Constraint != v.Constraint {
					t.Errorf("constraint = %q, want %q", ce.Constraint, v.Constraint)
				}
				for _, s := range v.DeviceHas {
					if !strings.Contains(ce.Detail, s) {
						t.Errorf("device detail %q lacks %q", ce.Detail, s)
					}
				}
				for _, s := range v.DeviceHasNot {
					if strings.Contains(ce.Detail, s) || strings.Contains(got.Error(), s) {
						t.Errorf("device detail %q or error %q has %q", ce.Detail, got.Error(), s)
					}
				}
				for _, s := range v.LogHas {
					if !strings.Contains(ce.LogDetail, s) {
						t.Errorf("log detail %q lacks %q", ce.LogDetail, s)
					}
				}
				for _, s := range v.LogHasNot {
					if strings.Contains(ce.LogDetail, s) {
						t.Errorf("log detail %q has %q", ce.LogDetail, s)
					}
				}
			}
		})
	}
}

func TestClassifyNil(t *testing.T) {
	if classify(nil) != nil {
		t.Error("classify(nil) is not nil")
	}
}
