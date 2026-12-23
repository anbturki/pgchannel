package realtime

import (
	"errors"
	"slices"
	"strings"
)

// ChangeFilter is one condition of a change subscription's filter, column=operator.value:
// Values holds an in filter's list, Value any other's.
type ChangeFilter struct {
	Column   string
	Operator FilterOperator
	Negate   bool
	Value    string
	Values   []string
}

var errFilterInvalid = errors.New("realtime: the change filter is not valid")

const (
	filterSeparator  = ','
	filterAssignment = "="
	operatorEnd      = "."
	listOpen         = '('
	listClose        = ')'
	quote            = '"'
	escape           = '\\'
)

// filterParser reads a filter within the server's bounds.
type filterParser struct {
	maxInValues   int64
	maxConditions int64
	// patterns allows match and imatch: a regular expression can take the database seconds
	// a row, so only a secret key may send one.
	patterns bool
}

// parse reads a filter: conditions joined by commas outside parentheses and quotes, all
// of which must match. The splitting follows supabase/realtime's parse_filters
// (lib/extensions/postgres_cdc_rls/subscriptions.ex, Apache-2.0), rewritten here.
func (p filterParser) parse(filter string) ([]ChangeFilter, error) {
	trimmed := strings.TrimSpace(filter)
	if trimmed == "" {
		return nil, nil
	}
	segments := splitOutside(trimmed, filterSeparator, true)
	if int64(len(segments)) > p.maxConditions {
		return nil, errFilterInvalid
	}
	filters := make([]ChangeFilter, 0, len(segments))
	for _, segment := range segments {
		parsed, err := p.condition(strings.TrimSpace(segment))
		if err != nil {
			return nil, err
		}
		filters = append(filters, parsed)
	}
	return filters, nil
}

func (p filterParser) condition(segment string) (ChangeFilter, error) {
	column, rest, found := strings.Cut(segment, filterAssignment)
	if !found || column == "" {
		return ChangeFilter{}, errFilterInvalid
	}
	rest, negate := strings.CutPrefix(rest, negationPrefix)
	operator, value, found := strings.Cut(rest, operatorEnd)
	if !found || !knownFilterOperator(FilterOperator(operator)) {
		return ChangeFilter{}, errFilterInvalid
	}
	parsed := ChangeFilter{Column: column, Operator: FilterOperator(operator), Negate: negate}
	return p.withValue(parsed, value)
}

func (p filterParser) withValue(filter ChangeFilter, value string) (ChangeFilter, error) {
	switch filter.Operator {
	case FilterMatch, FilterImatch:
		if !p.patterns {
			return ChangeFilter{}, errFilterInvalid
		}
		filter.Value = unquoted(value)
	case FilterIn:
		values, err := listOf(value)
		if err != nil || int64(len(values)) > p.maxInValues {
			return ChangeFilter{}, errFilterInvalid
		}
		filter.Values = values
	case FilterIs:
		if !slices.Contains(IsValues, value) {
			return ChangeFilter{}, errFilterInvalid
		}
		filter.Value = value
	default:
		filter.Value = unquoted(value)
	}
	return filter, nil
}

// listOf reads an in filter's (a,b,"c,d") list.
func listOf(value string) ([]string, error) {
	isList := len(value) >= 2 && value[0] == listOpen && value[len(value)-1] == listClose
	if !isList {
		return nil, errFilterInvalid
	}
	inner := value[1 : len(value)-1]
	if strings.TrimSpace(inner) == "" {
		return nil, errFilterInvalid
	}
	items := splitOutside(inner, filterSeparator, false)
	values := make([]string, 0, len(items))
	for _, item := range items {
		values = append(values, unquoted(strings.TrimSpace(item)))
	}
	return values, nil
}

// splitOutside splits text at sep where it is outside double quotes and, when nested is
// set, outside parentheses; a backslash inside quotes keeps the next character.
func splitOutside(text string, sep byte, nested bool) []string {
	var parts []string
	var current strings.Builder
	depth, quoted, escaped := 0, false, false
	for i := 0; i < len(text); i++ {
		char := text[i]
		isSplit := char == sep && !quoted && depth == 0
		if isSplit {
			parts = append(parts, current.String())
			current.Reset()
			continue
		}
		current.WriteByte(char)
		quoted, escaped = quoteState(char, quoted, escaped)
		if nested && !quoted {
			depth = depthAfter(char, depth)
		}
	}
	return append(parts, current.String())
}

func quoteState(char byte, quoted, escaped bool) (bool, bool) {
	switch {
	case escaped:
		return quoted, false
	case quoted && char == escape:
		return quoted, true
	case char == quote:
		return !quoted, false
	}
	return quoted, false
}

func depthAfter(char byte, depth int) int {
	switch char {
	case listOpen:
		return depth + 1
	case listClose:
		return max(0, depth-1)
	}
	return depth
}

// unquoted is a "quoted" value without its quotes and escapes; anything else as it is.
func unquoted(value string) string {
	isQuoted := len(value) >= 2 && value[0] == quote && value[len(value)-1] == quote
	if !isQuoted {
		return value
	}
	var out strings.Builder
	inner := value[1 : len(value)-1]
	for i := 0; i < len(inner); i++ {
		if inner[i] == escape && i+1 < len(inner) {
			i++
		}
		out.WriteByte(inner[i])
	}
	return out.String()
}
