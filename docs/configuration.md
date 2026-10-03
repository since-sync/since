# Configuration

Since reads its configuration from two places: the database connection from the environment, and everything else from one JSON file. The file holds no secrets. The reference below is normative; the JSON Schema printed by `since schema` enforces the same rules in an editor, and `since check-config` enforces them from the command line.

## Database connection (environment)

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `SYNC_DB_TYPE` | yes | — | `postgres`, `mongodb`, `mysql`, `sqlserver` |
| `SYNC_DB_HOST` | yes | — | |
| `SYNC_DB_NAME` | yes | — | Database name |
| `SYNC_DB_USER` | yes | — | A least-privilege role |
| `SYNC_DB_PASSWORD` | yes | — | |
| `SYNC_DB_PORT` | no | 5432 / 27017 / 3306 / 1433 | By type |
| `SYNC_DB_SCHEMA` | no | `public` / `dbo` | Postgres and SQL Server only; ignored elsewhere |
| `SYNC_DB_TLS` | no | `true` | `true` or `false` |
| `DATABASE_URL` | alternative | — | One connection URL instead of the above |

`DATABASE_URL` accepts `postgres://`, `postgresql://`, `mongodb://`, `mongodb+srv://`, `mysql://`, `mariadb://`, `sqlserver://`, and `mssql://`. The database name comes from the path, or from a `database=` query parameter for SQL Server. A query parameter of `sslmode`, `ssl`, `tls`, or `encrypt` set to `disable` or `false` turns TLS off. Any other query parameters are passed through to the driver untouched.

If both are set, every `SYNC_DB_*` variable that is present overrides the value parsed from `DATABASE_URL`. This lets a platform supply the URL while a secret store supplies the password.

Since never logs a password or a raw connection URL.

## The config file

The file is JSON with `//` line comments allowed. Unknown fields are errors, so a typo cannot silently disable a table. Example:

```jsonc
{
  "mode": "pull",                          // "pull" | "pull-push"
  "auth": {
    "issuer": "https://auth.example.com",
    "jwks": "https://auth.example.com/.well-known/jwks.json",
    "scopeClaim": "scope"
  },
  "tables": {
    "employees": {
      "scopes": { "tenant_id": true, "site_id": true },
      "exclude": ["password_hash", "internal_notes"],
      "conflict": "reject"                   // "reject" | "last-write-wins"
    },
    "training_records": {
      "scopeVia": { "employee_id": "employees" },
      "conflict": "last-write-wins"
    },
    "shift_types": {
      "scopes": { "tenant_id": true },
      "writable": false
    }
  },
  "journal": { "retentionHours": 72 }
}
```

### Secret references

String values may reference the environment and the filesystem. References are resolved once, when the file is loaded.

| Form | Meaning |
| --- | --- |
| `${NAME}` | Replaced by the environment variable `NAME`. An unset variable is an error. Several references may appear in one value. |
| `file://path` | The whole value is replaced by the contents of `path`, with trailing whitespace removed. Relative paths resolve against the working directory. `${NAME}` inside the path is expanded first. |

This works with Kubernetes secrets, Vault Agent, Infisical, and AWS Secrets Manager through their file or environment injectors, without a vendor SDK in the binary.

### Top level

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `mode` | `"pull"` or `"pull-push"` | `"pull"` | `pull` delivers changes and rejects every push. `pull-push` also accepts client writes on writable tables. |
| `auth` | object | required | How client tokens are verified. |
| `tables` | object | required, at least one | The synced tables, by name. |
| `journal` | object | `{}` | Bounds on the change journal. |

### `auth`

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `issuer` | http(s) URL | required | The expected `iss` claim. |
| `jwks` | http(s) URL or JSON | required | Where to fetch the issuer's signing keys. A value that starts with `{` is taken as the key set itself, which is how a `file://` reference to a JWKS document is used. |
| `scopeClaim` | string | `"scope"` | The claim carrying the scope array, for example `["tenant:42", "site:7"]`. At most one value per dimension. |

### `tables.<name>`

Each table declares exactly one of `scopes` and `scopeVia`.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `scopes` | object of `column: true` | — | The columns that count as scope. A row is delivered only when every listed column matches the token. A table that lists only `tenant_id` matches on tenant and ignores site. |
| `scopeVia` | object with one entry `fkColumn: table` | — | Reach scope through a foreign key. The target must be a configured table that declares `scopes` itself: one hop, never two. |
| `exclude` | array of column names | `[]` | Columns never delivered. All other columns sync. Scope columns and the `scopeVia` foreign key cannot be excluded. |
| `conflict` | `"reject"` or `"last-write-wins"` | `"reject"` | What happens when a push fails compare-and-set. `reject` returns the current row, the attempted change, and the fields that differ. `last-write-wins` applies the write anyway. Only consulted in `pull-push` mode. |
| `writable` | boolean | `true` | `false` marks reference data that never accepts client writes, whatever the mode. |

### `journal`

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `retentionHours` | positive integer | `72` | How long journal entries are kept. Must exceed the longest bootstrap; a client whose cursor falls off retention bootstraps again. |

## Validation

`since check-config --config since.json` loads the file and the environment and reports every problem at once, with the path to each field. These checks need no database:

- the file parses, with line and column on a syntax error;
- every field is known, with a suggestion for likely typos;
- every reference resolves;
- `mode`, `conflict`, and the auth URLs have valid values;
- every table declares `scopes` or `scopeVia`, not both and not neither;
- every `scopeVia` points at a configured table that declares `scopes`;
- no scope column or `scopeVia` foreign key is excluded;
- `retentionHours` is positive;
- the database connection is complete and the type is supported.

Checks that need the database catalog run at server startup, after these pass: configured tables and columns exist, the primary key is known, `scopeVia` columns are real foreign keys, scope columns are indexed (a warning with the `CREATE INDEX` statement, not a failure), and the change feed is enabled. `check-config` will run them too once the first connector lands.

## Reloading

Loading is a pure function of the file, the environment, and the filesystem. A reload reads the file again and re-runs every check above before the new configuration takes effect.
