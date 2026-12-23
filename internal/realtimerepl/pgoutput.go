package realtimerepl

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/anbturki/pgchannel/internal/realtime"
)

// The pgoutput messages of protocol version 1 this reader asks for (PostgreSQL 18 docs,
// 54.9 Logical Replication Message Formats): no streamed or two-phase transaction is
// requested, so none of their messages, nor the Xid field they add, ever arrives.
const (
	messageBegin    = 'B'
	messageCommit   = 'C'
	messageOrigin   = 'O'
	messageRelation = 'R'
	messageType     = 'Y'
	messageInsert   = 'I'
	messageUpdate   = 'U'
	messageDelete   = 'D'
	messageTruncate = 'T'
	messageLogical  = 'M'
)

// The parts of an Insert, Update or Delete, and the kinds of a TupleData column.
const (
	tupleNew      = 'N'
	tupleKey      = 'K'
	tupleOld      = 'O'
	columnNull    = 'n'
	columnToasted = 'u'
	columnText    = 't'
)

// keyColumnFlag marks a Relation column as part of the replica identity;
// messageTransactional a Message written in its transaction.
const (
	keyColumnFlag        = 1
	messageTransactional = 1
)

var (
	errRelationUnknown   = errors.New("realtimerepl: a change names a relation the stream has not described")
	errTooManyRelations  = errors.New("realtimerepl: the stream described more relations than the reader keeps")
	errUnexpectedMessage = errors.New("realtimerepl: a replication message this reader did not ask for")
	errTupleShape        = errors.New("realtimerepl: a row does not match its relation")
)

// decoded is what one pgoutput message gives the sink: a change, a logical message, or the
// end of a transaction (commitEnd, where the reader may confirm up to).
type decoded struct {
	change    *realtime.Change
	message   *realtime.LogicalMessage
	commitEnd uint64
}

// decoder turns pgoutput messages into changes. It keeps the relations the stream has
// described, at most maxRelations, and the transaction under way.
type decoder struct {
	relations    map[uint32]*realtime.Relation
	maxRelations int
	commit       realtime.Commit
	inside       bool
}

func newDecoder(maxRelations int) *decoder {
	return &decoder{relations: map[uint32]*realtime.Relation{}, maxRelations: maxRelations}
}

// decode reads one pgoutput message; an Origin or Type message gives nothing.
func (d *decoder) decode(data []byte) (decoded, error) {
	if len(data) == 0 {
		return decoded{}, errMessageShort
	}
	in := &reader{data: data[1:]}
	result, err := d.dispatch(data[0], in)
	if err == nil {
		err = in.err
	}
	return result, err
}

func (d *decoder) dispatch(kind byte, in *reader) (decoded, error) {
	switch kind {
	case messageBegin:
		return decoded{}, d.begin(in)
	case messageCommit:
		return d.end(in), nil
	case messageOrigin, messageType:
		return decoded{}, nil
	case messageRelation:
		return decoded{}, d.relation(in)
	case messageInsert, messageUpdate, messageDelete:
		return d.rowChange(kind, in)
	case messageTruncate:
		return d.truncate(in)
	case messageLogical:
		return d.logical(in), nil
	}
	return decoded{}, fmt.Errorf("%w: %q", errUnexpectedMessage, kind)
}

// begin: the final LSN of the transaction and its commit time come first, so every change
// carries both before the Commit arrives.
func (d *decoder) begin(in *reader) error {
	finalLSN := in.uint64()
	committed := timeOf(int64(in.uint64()))
	in.uint32()
	d.commit = realtime.Commit{LSN: finalLSN, Time: committed}
	d.inside = true
	return nil
}

// end reads a Commit: flags, the commit LSN, the transaction's end LSN and its time.
func (d *decoder) end(in *reader) decoded {
	in.byte()
	in.uint64()
	endLSN := in.uint64()
	in.uint64()
	d.inside = false
	return decoded{commitEnd: endLSN}
}

func (d *decoder) relation(in *reader) error {
	relation := &realtime.Relation{ID: in.uint32(), Schema: in.string(), Table: in.string()}
	in.byte()
	count := int(in.uint16())
	for range count {
		flags := in.byte()
		column := realtime.Column{Name: in.string(), TypeID: in.uint32(), Key: flags&keyColumnFlag != 0}
		in.uint32()
		if in.err != nil {
			return in.err
		}
		relation.Columns = append(relation.Columns, column)
	}
	_, known := d.relations[relation.ID]
	if !known && len(d.relations) >= d.maxRelations {
		return errTooManyRelations
	}
	d.relations[relation.ID] = relation
	return nil
}

// rowChange reads an Insert ('N' then the row), an Update (an optional 'K' or 'O' row, then
// 'N' and the row) or a Delete ('K' or 'O' and the row).
func (d *decoder) rowChange(kind byte, in *reader) (decoded, error) {
	relation, err := d.relationOf(in.uint32())
	if err != nil {
		return decoded{}, err
	}
	change := &realtime.Change{Kind: changeKinds[kind], Relation: relation, Commit: d.commit}
	part := in.byte()
	if part == tupleKey || part == tupleOld {
		change.OldIsKey = part == tupleKey
		if change.Old, err = rowOf(in, relation); err != nil {
			return decoded{}, err
		}
		if kind == messageDelete {
			return decoded{change: change}, nil
		}
		part = in.byte()
	}
	if part != tupleNew {
		return decoded{}, errTupleShape
	}
	if change.New, err = rowOf(in, relation); err != nil {
		return decoded{}, err
	}
	return decoded{change: change}, nil
}

var changeKinds = map[byte]realtime.ChangeKind{
	messageInsert: realtime.ChangeInsert,
	messageUpdate: realtime.ChangeUpdate,
	messageDelete: realtime.ChangeDelete,
}

func (d *decoder) truncate(in *reader) (decoded, error) {
	count := int(in.uint32())
	in.byte()
	change := &realtime.Change{Kind: realtime.ChangeTruncate, Commit: d.commit}
	for range count {
		relation, err := d.relationOf(in.uint32())
		if err != nil {
			return decoded{}, err
		}
		change.Truncated = append(change.Truncated, relation)
	}
	return decoded{change: change}, nil
}

// logical reads a Message: its flags (54.9: 1 when transactional), its LSN, the prefix and
// the content, copied, since the buffer it arrived in is reused.
func (d *decoder) logical(in *reader) decoded {
	isTransactional := in.byte() == messageTransactional
	in.uint64()
	prefix := in.string()
	content := bytes.Clone(in.take(int(in.uint32())))
	return decoded{message: &realtime.LogicalMessage{Transactional: isTransactional, Prefix: prefix, Content: content}}
}

func (d *decoder) relationOf(id uint32) (*realtime.Relation, error) {
	relation := d.relations[id]
	if relation == nil {
		return nil, errRelationUnknown
	}
	return relation, nil
}

// rowOf reads a TupleData: one value per column of the relation, in text form.
func rowOf(in *reader, relation *realtime.Relation) (realtime.Row, error) {
	count := int(in.uint16())
	if count != len(relation.Columns) {
		return nil, errTupleShape
	}
	row := make(realtime.Row, 0, count)
	for range count {
		value, err := valueOf(in)
		if err != nil {
			return nil, err
		}
		row = append(row, value)
	}
	return row, in.err
}

func valueOf(in *reader) (realtime.Value, error) {
	switch in.byte() {
	case columnNull:
		return realtime.Value{State: realtime.ValueNull}, nil
	case columnToasted:
		return realtime.Value{State: realtime.ValueUnchanged}, nil
	case columnText:
		text := in.take(int(in.uint32()))
		return realtime.Value{State: realtime.ValueText, Text: string(text)}, nil
	}
	if in.err != nil {
		return realtime.Value{}, in.err
	}
	return realtime.Value{}, errTupleShape
}
