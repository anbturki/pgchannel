package realtime

import "context"

// recheck judges a group whose check failed, one part at a time: the row alone, then each
// distinct filter alone, so a filter failing on one subscriber's value costs only the
// subscriptions that hold it. Any other failure fails the whole group, which is told.
func (c *ChangeSubscriptions) recheck(ctx context.Context, check ChangeCheck) (ChangeVerdict, error) {
	row := check
	row.Filters = nil
	verdict, err := c.check(ctx, row)
	if err != nil || !verdict.Readable {
		return verdict, err
	}
	distinct, places := distinctOf(check.Filters)
	answered := make([]bool, len(distinct))
	alone := filtersOnly(check)
	for i, filter := range distinct {
		alone.Filters = [][]ChangeFilter{filter}
		judged, err := c.checkBatch(ctx, alone)
		if err != nil && !rejectsValue(err) {
			return ChangeVerdict{}, err
		}
		answered[i] = err == nil && judged.Matches[0]
	}
	verdict.Matches = make([]bool, len(places))
	for i, place := range places {
		verdict.Matches[i] = answered[place]
	}
	return verdict, nil
}
