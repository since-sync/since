package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
)

// DBType identifies the source database engine.
type DBType string

const (
	Postgres  DBType = "postgres"
	MongoDB   DBType = "mongodb"
	MySQL     DBType = "mysql"
	SQLServer DBType = "sqlserver"
)

// DBTypes lists the accepted values of SYNC_DB_TYPE.
var DBTypes = []DBType{Postgres, MongoDB, MySQL, SQLServer}

// Database is the source database connection, read from the environment.
type Database struct {
	Type     DBType
	Host     string
	Port     int
	Name     string
	User     string
	Password string
	// Schema is the namespace tables live in. It applies to Postgres
	// (default "public") and SQL Server (default "dbo") and is empty for
	// MongoDB and MySQL, where the database is the namespace.
	Schema string
	// TLS is whether to encrypt the connection. Default true.
	TLS bool
	// SRV is true for a mongodb+srv:// URL: the host is a DNS seed list
	// and carries no port.
	SRV bool
	// Params holds any query parameters from DATABASE_URL that Since does
	// not interpret itself. Connectors pass them through to the driver.
	Params map[string]string
}

// Environment variable names.
const (
	EnvDBType     = "SYNC_DB_TYPE"
	EnvDBHost     = "SYNC_DB_HOST"
	EnvDBPort     = "SYNC_DB_PORT"
	EnvDBName     = "SYNC_DB_NAME"
	EnvDBUser     = "SYNC_DB_USER"
	EnvDBPassword = "SYNC_DB_PASSWORD"
	EnvDBSchema   = "SYNC_DB_SCHEMA"
	EnvDBTLS      = "SYNC_DB_TLS"
	EnvDBURL      = "DATABASE_URL"
)

var discreteEnv = []string{EnvDBType, EnvDBHost, EnvDBPort, EnvDBName, EnvDBUser, EnvDBPassword, EnvDBSchema, EnvDBTLS}

// DatabaseFromEnv reads the connection from the environment. DATABASE_URL,
// when set, is parsed first; any SYNC_DB_* variable that is also set
// overrides the corresponding field. lookup defaults to os.LookupEnv.
//
// Error messages never include a password or the raw URL.
func DatabaseFromEnv(lookup func(string) (string, bool)) (*Database, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	get := func(key string) string {
		v, _ := lookup(key)
		return strings.TrimSpace(v)
	}

	anyDiscrete := false
	for _, k := range discreteEnv {
		if get(k) != "" {
			anyDiscrete = true
			break
		}
	}
	rawURL := get(EnvDBURL)
	if !anyDiscrete && rawURL == "" {
		return nil, fmt.Errorf("database connection is not configured: set %s, %s, %s, %s and %s, or %s",
			EnvDBType, EnvDBHost, EnvDBName, EnvDBUser, EnvDBPassword, EnvDBURL)
	}

	db := &Database{TLS: true}
	if rawURL != "" {
		if err := db.fromURL(rawURL); err != nil {
			return nil, fmt.Errorf("%s: %w", EnvDBURL, err)
		}
	}

	if v := get(EnvDBType); v != "" {
		db.Type = DBType(strings.ToLower(v))
	}
	if v := get(EnvDBHost); v != "" {
		db.Host = v
	}
	if v := get(EnvDBName); v != "" {
		db.Name = v
	}
	if v := get(EnvDBUser); v != "" {
		db.User = v
	}
	if v := get(EnvDBPassword); v != "" {
		db.Password = v
	}
	if v := get(EnvDBSchema); v != "" {
		db.Schema = v
	}
	if v := get(EnvDBPort); v != "" {
		port, err := strconv.Atoi(v)
		if err != nil || port < 1 || port > 65535 {
			return nil, fmt.Errorf("%s: %q is not a valid port", EnvDBPort, v)
		}
		db.Port = port
	}
	if v := get(EnvDBTLS); v != "" {
		on, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("%s: %q is not a boolean; use true or false", EnvDBTLS, v)
		}
		db.TLS = on
	}

	if db.Type == "" {
		return nil, fmt.Errorf("%s is required: one of %s", EnvDBType, joinTypes())
	}
	if !knownType(db.Type) {
		return nil, fmt.Errorf("%s: %q is not supported; use one of %s", EnvDBType, db.Type, joinTypes())
	}

	var missing []string
	for _, f := range []struct{ env, val string }{
		{EnvDBHost, db.Host}, {EnvDBName, db.Name}, {EnvDBUser, db.User}, {EnvDBPassword, db.Password},
	} {
		if f.val == "" {
			missing = append(missing, f.env)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("database connection is incomplete: missing %s", strings.Join(missing, ", "))
	}

	db.applyDefaults()
	return db, nil
}

func (db *Database) applyDefaults() {
	if db.Port == 0 && !db.SRV {
		db.Port = map[DBType]int{Postgres: 5432, MongoDB: 27017, SQLServer: 1433, MySQL: 3306}[db.Type]
	}
	switch db.Type {
	case Postgres:
		if db.Schema == "" {
			db.Schema = "public"
		}
	case SQLServer:
		if db.Schema == "" {
			db.Schema = "dbo"
		}
	default:
		db.Schema = ""
	}
}

var urlSchemes = map[string]DBType{
	"postgres": Postgres, "postgresql": Postgres,
	"mongodb": MongoDB, "mongodb+srv": MongoDB,
	"mysql": MySQL, "mariadb": MySQL,
	"sqlserver": SQLServer, "mssql": SQLServer,
}

// fromURL fills the fields from a connection URL. Multi-host MongoDB URLs
// (host1,host2) keep the whole host list in Host; the default port applies.
func (db *Database) fromURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		// url.Error echoes the URL, which may hold a password.
		return errors.New("not a valid URL")
	}
	t, ok := urlSchemes[strings.ToLower(u.Scheme)]
	if !ok {
		return fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	db.Type = t
	db.SRV = strings.EqualFold(u.Scheme, "mongodb+srv")

	if t == MongoDB && (db.SRV || strings.Contains(u.Host, ",")) {
		db.Host = u.Host
	} else {
		db.Host = u.Hostname()
		if p := u.Port(); p != "" {
			port, err := strconv.Atoi(p)
			if err != nil {
				return fmt.Errorf("%q is not a valid port", p)
			}
			db.Port = port
		}
	}
	if u.User != nil {
		db.User = u.User.Username()
		db.Password, _ = u.User.Password()
	}
	db.Name = strings.TrimPrefix(u.Path, "/")

	q := u.Query()
	if db.Name == "" {
		db.Name = q.Get("database")
	}
	q.Del("database")
	for _, k := range []string{"sslmode", "ssl", "tls", "encrypt"} {
		if v, ok := q[k]; ok && len(v) > 0 {
			switch strings.ToLower(v[0]) {
			case "disable", "disabled", "false", "0", "off", "no":
				db.TLS = false
				q.Del(k)
			}
		}
	}
	if len(q) > 0 {
		db.Params = make(map[string]string, len(q))
		for k, v := range q {
			db.Params[k] = v[0]
		}
	}
	return nil
}

// String describes the connection without the password. It is safe to log.
func (db *Database) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "type=%s host=%s port=%d name=%s user=%s", db.Type, db.Host, db.Port, db.Name, db.User)
	if db.Schema != "" {
		fmt.Fprintf(&b, " schema=%s", db.Schema)
	}
	fmt.Fprintf(&b, " tls=%t", db.TLS)
	if db.SRV {
		b.WriteString(" srv=true")
	}
	if len(db.Params) > 0 {
		keys := make([]string, 0, len(db.Params))
		for k := range db.Params {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fmt.Fprintf(&b, " params=%s", strings.Join(keys, ","))
	}
	return b.String()
}

func knownType(t DBType) bool {
	for _, k := range DBTypes {
		if k == t {
			return true
		}
	}
	return false
}

func joinTypes() string {
	s := make([]string, len(DBTypes))
	for i, t := range DBTypes {
		s[i] = string(t)
	}
	return strings.Join(s, ", ")
}
