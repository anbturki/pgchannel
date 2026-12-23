package realtimepg

import (
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// Row aliases of the check's statement: the new row, the old row and the row its filters
// read (the new one, or the old one of a delete).
const (
	newAlias      = "n"
	oldAlias      = "o"
	filteredAlias = "f"
	tableAlias    = "t"
	textCast      = "::pg_catalog.text::"
	textListCast  = "::pg_catalog.text[]::"
	noRecord      = "null::pg_catalog.jsonb"
)

// Each operator's SQL, qualified so no operator of the session's path stands in
// (after supabase/realtime's check_equality_op).
var filterSQL = map[realtime.FilterOperator]string{
	realtime.FilterEq:     "operator(pg_catalog.=)",
	realtime.FilterNeq:    "operator(pg_catalog.<>)",
	realtime.FilterLt:     "operator(pg_catalog.<)",
	realtime.FilterLte:    "operator(pg_catalog.<=)",
	realtime.FilterGt:     "operator(pg_catalog.>)",
	realtime.FilterGte:    "operator(pg_catalog.>=)",
	realtime.FilterLike:   "operator(pg_catalog.~~)",
	realtime.FilterIlike:  "operator(pg_catalog.~~*)",
	realtime.FilterMatch:  "operator(pg_catalog.~)",
	realtime.FilterImatch: "operator(pg_catalog.~*)",
}

var (
	errFilterUnknown = errors.New("realtimepg: a filter the check cannot write")
	errKeyUnknown    = errors.New("realtimepg: a current row asked for without its primary key")
)

// statement is SQL text and its parameters, every value a parameter; isValues are the
// values an is filter takes, written as their SQL keywords.
type statement struct {
	text     strings.Builder
	args     []any
	isValues []string
}

func (s *statement) param(value any) string {
	s.args = append(s.args, value)
	return "$" + strconv.Itoa(len(s.args))
}

// buildCheck writes one statement: the new and old rows as JSON, each subscription's
// filters as a JSON array of booleans, and whether the row the caller reads holds the
// change's values.
func buildCheck(check realtime.ChangeCheck, isValues []string) (*statement, error) {
	s := &statement{isValues: isValues}
	rendered, old := recordOf(check.New, newAlias), recordOf(check.Old, oldAlias)
	if check.Current {
		rendered, old = noRecord, noRecord
	}
	s.text.WriteString("select " + rendered + ", " + old)
	s.text.WriteString(", pg_catalog.to_jsonb(array[")
	for i, filters := range check.Filters {
		if i > 0 {
			s.text.WriteString(", ")
		}
		if err := s.writeMatch(check, filters); err != nil {
			return nil, err
		}
	}
	s.text.WriteString("]::pg_catalog.bool[]), ")
	s.text.WriteString(holdsOf(check))
	if check.Current {
		return s, s.writeFromCurrent(check)
	}
	s.writeFrom(check)
	return s, nil
}

// writeFromCurrent takes the filtered row from the table itself, by the new row's key.
func (s *statement) writeFromCurrent(check realtime.ChangeCheck) error {
	keys, found := keyMatchOf(check, filteredAlias)
	if !found {
		return errKeyUnknown
	}
	s.text.WriteString(" from ")
	s.writeRow(check.Shape, check.New, newAlias)
	s.text.WriteString(", " + tableOf(check) + " " + filteredAlias + " where " + keys)
	return nil
}

func tableOf(check realtime.ChangeCheck) string {
	return pgx.Identifier{check.Table.Schema, check.Table.Table}.Sanitize()
}

func recordOf(row realtime.RowValues, alias string) string {
	if row == nil {
		return noRecord
	}
	return "pg_catalog.to_jsonb(" + alias + ")"
}

func (s *statement) writeFrom(check realtime.ChangeCheck) {
	rows := []struct {
		values realtime.RowValues
		alias  string
	}{{check.New, newAlias}, {check.Old, oldAlias}, {check.Filtered, filteredAlias}}
	separator := " from "
	for _, row := range rows {
		if row.values == nil {
			continue
		}
		s.text.WriteString(separator)
		s.writeRow(check.Shape, row.values, row.alias)
		separator = ", "
	}
}

// writeRow is a subquery of the row's known columns, each cast from its text to the
// column's type.
func (s *statement) writeRow(shape realtime.TableShape, values realtime.RowValues, alias string) {
	s.text.WriteString("(select")
	separator := " "
	for _, column := range shape.Columns {
		value, known := values[column.Name]
		if !known {
			continue
		}
		s.text.WriteString(separator)
		s.text.WriteString(s.param(textOf(value)) + textCast + column.Type + " as " + identifier(column.Name))
		separator = ", "
	}
	s.text.WriteString(") " + alias)
}

func textOf(value realtime.Value) any {
	if value.State != realtime.ValueText {
		return nil
	}
	return value.Text
}

// writeMatch is one subscription's filters, all of which must hold; none always matches.
func (s *statement) writeMatch(check realtime.ChangeCheck, filters []realtime.ChangeFilter) error {
	if len(filters) == 0 {
		s.text.WriteString("true")
		return nil
	}
	conditions := make([]string, 0, len(filters))
	for _, filter := range filters {
		condition, err := s.conditionOf(check, filter)
		if err != nil {
			return err
		}
		conditions = append(conditions, "("+condition+")")
	}
	s.text.WriteString("coalesce(" + strings.Join(conditions, " and ") + ", false)")
	return nil
}

// conditionOf is one filter on the filtered row; a column the row does not carry never
// matches.
func (s *statement) conditionOf(check realtime.ChangeCheck, filter realtime.ChangeFilter) (string, error) {
	column, found := columnOf(check.Shape, filter.Column)
	_, carried := check.Filtered[filter.Column]
	if !found || !carried {
		return "false", nil
	}
	condition, err := s.comparisonOf(filteredAlias+"."+identifier(column.Name), column.Type, filter)
	if err != nil || !filter.Negate {
		return condition, err
	}
	return "not (" + condition + ")", nil
}

func (s *statement) comparisonOf(operand, columnType string, filter realtime.ChangeFilter) (string, error) {
	switch filter.Operator {
	case realtime.FilterIn:
		return operand + " operator(pg_catalog.=) any(" + s.param(filter.Values) + textListCast + columnType + "[])", nil
	case realtime.FilterIs:
		if !slices.Contains(s.isValues, filter.Value) {
			return "", errFilterUnknown
		}
		return operand + " is " + filter.Value, nil
	case realtime.FilterIsDistinct:
		return "(" + operand + " operator(pg_catalog.=) " + s.param(filter.Value) + textCast + columnType + ") is not true", nil
	}
	operator, known := filterSQL[filter.Operator]
	if !known {
		return "", errFilterUnknown
	}
	return operand + " " + operator + " " + s.param(filter.Value) + textCast + columnType, nil
}

// holdsOf is whether the row the caller's role reads by the new row's primary key, as the
// table stands now, holds the change's values in every column the role reads: null when it
// reads none, true when not asked. The policy judges the row as it is now, so a row that
// changed since would otherwise carry the change's earlier values to a reader the policy
// admits only now.
func holdsOf(check realtime.ChangeCheck) string {
	if !check.CheckRow {
		return "true"
	}
	keys, found := keyMatchOf(check, tableAlias)
	if !found {
		return "null::pg_catalog.bool"
	}
	return "(select pg_catalog.bool_or(" + sameValuesOf(check) + ") from " + tableOf(check) + " " + tableAlias + " where " + keys + ")"
}

// keyMatchOf is the current row's primary key equal to the new row's, or false when the
// table has no key or the change did not carry all of it.
func keyMatchOf(check realtime.ChangeCheck, current string) (string, bool) {
	var keys []string
	for _, column := range check.Shape.Columns {
		if !column.Key {
			continue
		}
		if _, carried := check.New[column.Name]; !carried {
			return "", false
		}
		name := identifier(column.Name)
		keys = append(keys, current+"."+name+" operator(pg_catalog.=) "+newAlias+"."+name)
	}
	return strings.Join(keys, " and "), len(keys) > 0
}

// sameValuesOf compares the columns the role reads and the change carried as JSON, which
// every type has, where not every type has an equality operator.
func sameValuesOf(check realtime.ChangeCheck) string {
	var current, changed []string
	for _, column := range check.Shape.Columns {
		if _, carried := check.New[column.Name]; !carried || !column.Readable {
			continue
		}
		name := identifier(column.Name)
		current = append(current, tableAlias+"."+name)
		changed = append(changed, newAlias+"."+name)
	}
	return "pg_catalog.to_jsonb(row(" + strings.Join(current, ", ") + ")) operator(pg_catalog.=) pg_catalog.to_jsonb(row(" +
		strings.Join(changed, ", ") + "))"
}

func columnOf(shape realtime.TableShape, name string) (realtime.ShapeColumn, bool) {
	at := slices.IndexFunc(shape.Columns, func(column realtime.ShapeColumn) bool { return column.Name == name })
	if at < 0 {
		return realtime.ShapeColumn{}, false
	}
	return shape.Columns[at], true
}

func identifier(name string) string { return pgx.Identifier{name}.Sanitize() }

func isCallerRole(role string) bool { return slices.Contains(callerRoles, role) }
