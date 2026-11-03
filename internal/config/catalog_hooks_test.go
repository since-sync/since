package config

import "testing"

// hookCatalog adds the optional hooks a connector can implement for its own
// wording and its own per-table checks.
type hookCatalog struct {
	fakeCatalog
}

func (hookCatalog) TableProblems(table string, t Table, writable bool) []string {
	if table == "employees" && writable {
		return []string{"is a view"}
	}
	return nil
}
func (hookCatalog) NoTable(table string) string     { return "collection does not exist in the database" }
func (hookCatalog) CannotWrite(table string) string { return "grant insert and update on it" }

func TestCatalogHooksAddProblemsAndWording(t *testing.T) {
	cfg, err := Parse([]byte(twoTables), Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	cat := hookCatalog{goodCatalog()}
	delete(cat.tables, "training_records")
	cat.readOnly = map[string]bool{"employees": true}
	_, problems := catalogProblems(t, cfg, cat)
	wantProblem(t, problems, "tables.employees: is a view")
	wantProblem(t, problems, "tables.training_records: collection does not exist in the database")
	wantProblem(t, problems, "tables.employees: the database role cannot write to this table; grant insert and update on it")
}
