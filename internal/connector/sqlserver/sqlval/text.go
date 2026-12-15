package sqlval

// Text parameters (docs/design/sqlserver.md 7.3). Every string goes to the
// server as nvarchar, the driver's default for a Go string. The driver
// sends an mssql.VarChar as its raw UTF-8 bytes and the server reads them
// in the column's code page, so any character outside ASCII would arrive
// changed: "café" stored as "cafÃ©", a key with an accent never found.
//
// A column of a code page type (char, varchar, text) therefore gets the
// parameter converted on the server, in the column's own collation, so the
// conversion uses the column's code page, a comparison seeks the column's
// index, and a comparison and an ORDER BY on the column agree. A character
// the code page cannot hold would be stored as '?' or as a look-alike
// ("ā" as "a"); Fits is the round trip that finds it, under a binary
// collation, in the statement itself.

import (
	"regexp"
	"strconv"
)

// binaryCollation compares text by code point, for the round trip.
const binaryCollation = "Latin1_General_BIN2"

// collationName is the spelling of a collation name: letters, digits and
// underscores. Anything else is never put in a statement.
var collationName = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// CodePage reports a type whose text is stored in its collation's code
// page: char, varchar and text.
func CodePage(typ string) bool {
	switch TypeName(typ) {
	case "char", "varchar", "text":
		return true
	}
	return false
}

// unicodeText reports a type stored as UTF-16 text.
func unicodeText(typ string) bool {
	switch TypeName(typ) {
	case "nchar", "nvarchar", "sysname", "ntext":
		return true
	}
	return false
}

// collate is " COLLATE <collation>", or "" for no collation or a name that
// is not one.
func collate(collation string) string {
	if collation == "" || !collationName.MatchString(collation) {
		return ""
	}
	return " COLLATE " + collation
}

// declared is the code page type a key or comparison parameter becomes:
// the column's own type and length, so the comparison seeks its index.
// text has no comparison of its own and becomes varchar(max).
func declared(typ string) string {
	name := TypeName(typ)
	if name == "text" {
		return "varchar(max)"
	}
	if n, ok := typeLength(typ); ok {
		return name + "(" + strconv.Itoa(n) + ")"
	}
	if name == "char" {
		return "char(1)" // char without a length is char(1)
	}
	return name + "(max)"
}

// Fits is the condition, true or false and never unknown for a non-NULL
// parameter, that the text of parameter p comes back unchanged from a
// value of type typ (a code page type) in collation: no character replaced
// by '?' or a look-alike, nothing cut short. It compares under a binary
// collation, so a changed case or accent counts as a change; the padding
// char(n) adds does not, as = ignores trailing spaces.
func Fits(p, typ, collation string) string {
	return "CAST(CAST(" + p + collate(collation) + " AS " + declared(typ) + ") AS nvarchar(max)) COLLATE " + binaryCollation +
		" = " + p + " COLLATE " + binaryCollation
}

// KeyExpr is parameter p, sent as nvarchar, as a value of a key column of
// type typ and collation, for =, IN and > against that column. A code page
// column gets it converted to its own type and length in its own
// collation; text the code page cannot hold exactly becomes NULL, which
// equals nothing and comes after nothing. A Unicode column gets it in its
// own collation. Any other type takes the parameter as it is.
func KeyExpr(p, typ, collation string) string {
	switch {
	case CodePage(typ):
		return "(CASE WHEN " + Fits(p, typ, collation) + " THEN CAST(" + p + collate(collation) + " AS " + declared(typ) + ") END)"
	case unicodeText(typ) && collate(collation) != "":
		return "(" + p + collate(collation) + ")"
	}
	return p
}

// ValueExpr is parameter p as a value written to a column of type typ and
// collation (design 7.3). Character and binary values are converted to the
// longest form of their kind, so the table's own column is what refuses a
// value that is too long (error 8152), instead of CAST cutting it short
// without a word; a code page value is converted in the column's
// collation, so with the column's code page. Every other type is
// converted to the declared type, so decimals and bigints never pass
// through a float. A code page value must be checked with Fits(p,
// "varchar(max)", collation) first.
func ValueExpr(p, typ, collation string) string {
	switch TypeName(typ) {
	case "char", "varchar", "text":
		return "CAST(" + p + collate(collation) + " AS varchar(max))"
	case "nchar", "nvarchar", "sysname", "ntext":
		return "CAST(" + p + " AS nvarchar(max))"
	case "binary", "varbinary", "image":
		return "CAST(" + p + " AS varbinary(max))"
	}
	return "CAST(" + p + " AS " + typ + ")"
}
