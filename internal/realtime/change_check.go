package realtime

import (
	"context"
	"encoding/json"
	"errors"
)

// maxStatementConditions bounds one statement's filter conditions, far below the 65535
// parameters the protocol takes.
const maxStatementConditions = 500

var errMatchesMissing = errors.New("realtime: the check did not answer every subscription")

// check judges the row and every distinct filter once, in as many bounded statements as the
// filters need, and answers a match for each of check.Filters.
func (c *ChangeSubscriptions) check(ctx context.Context, check ChangeCheck) (ChangeVerdict, error) {
	distinct, places := distinctOf(check.Filters)
	batches := batchesOf(distinct)
	first := check
	first.Filters = batches[0]
	verdict, err := c.checkBatch(ctx, first)
	if err != nil || !verdict.Readable {
		return verdict, err
	}
	answered := verdict.Matches
	rest := filtersOnly(check)
	for _, batch := range batches[1:] {
		rest.Filters = batch
		next, err := c.checkBatch(ctx, rest)
		if err != nil {
			return ChangeVerdict{}, err
		}
		answered = append(answered, next.Matches...)
	}
	verdict.Matches = make([]bool, len(places))
	for i, place := range places {
		verdict.Matches[i] = answered[place]
	}
	return verdict, nil
}

func (c *ChangeSubscriptions) checkBatch(ctx context.Context, check ChangeCheck) (ChangeVerdict, error) {
	verdict, err := c.deps.Access.Check(ctx, check)
	if err == nil && len(verdict.Matches) != len(check.Filters) {
		err = errMatchesMissing
	}
	return verdict, err
}

// filtersOnly is check without the row's rendering and access, which are answered once; a
// check of the current row still needs New to find it.
func filtersOnly(check ChangeCheck) ChangeCheck {
	if check.Current {
		return check
	}
	check.New, check.Old, check.CheckRow = nil, nil, false
	return check
}

// distinctOf is each filter once, and where each of filters stands among them.
func distinctOf(filters [][]ChangeFilter) (distinct [][]ChangeFilter, places []int) {
	index := map[string]int{}
	places = make([]int, 0, len(filters))
	for _, filter := range filters {
		key, _ := json.Marshal(filter)
		place, seen := index[string(key)]
		if !seen {
			place = len(distinct)
			index[string(key)] = place
			distinct = append(distinct, filter)
		}
		places = append(places, place)
	}
	return distinct, places
}

// batchesOf splits filters into batches of at most maxStatementConditions; there is always
// one, for the row.
func batchesOf(filters [][]ChangeFilter) [][][]ChangeFilter {
	batches := [][][]ChangeFilter{nil}
	size := 0
	for _, filter := range filters {
		if size > 0 && size+len(filter) > maxStatementConditions {
			batches = append(batches, nil)
			size = 0
		}
		last := len(batches) - 1
		batches[last] = append(batches[last], filter)
		size += len(filter)
	}
	return batches
}
