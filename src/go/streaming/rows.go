package streaming

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// The rows of a stream: how a program writes them and reads them. The
// ring that holds them is not part of the API.

// Column names one column of a stream for the row calls: the answer of
// Stream.Column. A column inside a struct has a
// dotted path ("pos.x").
type Column int32

// WireEntry maps Size bytes at byte Offset of a packed frame to the
// fixed-width column at Path.
type WireEntry = ring.WireEntry

// WireMap is a set of WireEntry made ready for a stream (Stream.WireMap).
type WireMap = ring.WireMap

func columnOf(r *ring.Ring, who, path string) (Column, error) {
	if r == nil {
		return 0, fmt.Errorf("%s: Column(%q): not connected yet, so the "+
			"stream's columns are not known", who, path)
	}
	leaf, err := r.Leaf(path)
	if err != nil {
		return 0, fmt.Errorf("%s: Column(%q): %w", who, path, err)
	}
	return Column(leaf), nil
}

// ---- writing ---------------------------------------------------------------

// current is the memory the stream's read calls read now: its ring. A
// connected stream's ring is its feed's: nil before the first
// connection, and another one after the writer started again.
func (s *Stream) current() *ring.Ring {
	if s.feed != nil {
		return s.feed.current()
	}
	return s.ring
}

// notWriter is the error of a write call on a connected stream.
func (s *Stream) notWriter(call string) error {
	return fmt.Errorf("stream %s: %s: the stream is connected: this program "+
		"reads it and does not write it. Its writer made it with CreateStream",
		s.Name, call)
}

// Schema is the stream's Arrow schema. A connected stream: of the
// columns it takes, and nil before the first connection.
func (s *Stream) Schema() *arrow.Schema {
	if r := s.current(); r != nil {
		return r.Schema()
	}
	return nil
}

// Column answers the column at path, for the setters and getters. On a
// connected stream it is an error before the first connection: the
// columns are not known yet (WaitConnected).
func (s *Stream) Column(path string) (Column, error) {
	return columnOf(s.current(), "stream "+s.Name, path)
}

// MutableRow is the row a writer is filling: the answer of
// Stream.MutableRow. Set its columns, then Commit the stream. A column
// that takes null and is not set is null.
type MutableRow struct {
	r      *ring.Ring
	number int64
}

// MutableRow begins the next row. ONE goroutine writes a stream. When
// the memory is full and a reader holds the oldest rows, it waits up to
// block for the reader to let go, and then returns an error. An error
// on a connected stream, as every write call is: this program does not
// write it.
func (s *Stream) MutableRow(block time.Duration) (MutableRow, error) {
	if s.feed != nil {
		return MutableRow{}, s.notWriter("MutableRow")
	}
	n, err := s.ring.RowBegin(block)
	return MutableRow{s.ring, n}, err
}

// RowNumber is the number of this row in the writer's run: the first
// row a writer commits is 0.
func (m MutableRow) RowNumber() int64 { return m.number }

func (m MutableRow) SetI64(c Column, v int64) error     { return m.r.SetI64(int32(c), v) }
func (m MutableRow) SetU64(c Column, v uint64) error    { return m.r.SetU64(int32(c), v) }
func (m MutableRow) SetF64(c Column, v float64) error   { return m.r.SetF64(int32(c), v) }
func (m MutableRow) SetBool(c Column, v bool) error     { return m.r.SetBool(int32(c), v) }
func (m MutableRow) SetBytes(c Column, v []byte) error  { return m.r.SetBytes(int32(c), v) }
func (m MutableRow) SetString(c Column, v string) error { return m.r.SetString(int32(c), v) }
func (m MutableRow) SetNull(c Column) error             { return m.r.SetNull(int32(c)) }

// SetList sets a list column: elems is the bytes of nElems elements.
func (m MutableRow) SetList(c Column, elems []byte, nElems int64) error {
	return m.r.SetList(int32(c), elems, nElems)
}

// FromWire puts one packed frame into the row, as the map says.
func (m MutableRow) FromWire(wm *WireMap, frame []byte) error {
	return m.r.FromWire(wm, frame)
}

// WireMap makes a map from the bytes of a packed frame to columns, for
// MutableRow.FromWire. Close it when done with it.
func (s *Stream) WireMap(entries []WireEntry) (*WireMap, error) {
	if s.feed != nil {
		return nil, s.notWriter("WireMap")
	}
	return s.ring.NewWireMap(entries)
}

// Append writes many rows at once, the rows of an Arrow record batch,
// and commits them: readers see them at once, as after Commit.
func (s *Stream) Append(rec arrow.RecordBatch) error {
	if s.feed != nil {
		return s.notWriter("Append")
	}
	err := s.ring.AppendRecord(rec)
	s.committed()
	return err
}

// ---- reading ---------------------------------------------------------------

// Row is one committed row in memory. Its getters answer the value,
// and whether it is null. A row stays readable until the memory is
// used again for newer rows; a getter then returns an error.
type Row struct {
	r      *ring.Ring
	number int64
}

// RowNumber is the number of this row in its writer's run: the first
// row a writer commits is 0.
func (w Row) RowNumber() int64 { return w.number }

func (w Row) I64(c Column) (v int64, null bool, err error)   { return w.r.GetI64(w.number, int32(c)) }
func (w Row) U64(c Column) (v uint64, null bool, err error)  { return w.r.GetU64(w.number, int32(c)) }
func (w Row) F64(c Column) (v float64, null bool, err error) { return w.r.GetF64(w.number, int32(c)) }
func (w Row) Bool(c Column) (v bool, null bool, err error)   { return w.r.GetBool(w.number, int32(c)) }
func (w Row) Bytes(c Column) (v []byte, null bool, err error) {
	return w.r.GetBytes(w.number, int32(c))
}

func newestRow(r *ring.Ring) (Row, bool) {
	if r == nil {
		return Row{}, false
	}
	n := r.NewestSeq()
	if n < 0 {
		return Row{}, false
	}
	return Row{r, n}, true
}

// ReadCursor is a read cursor: the next row of a stream's memory that
// this program reads. Next gives the rows committed since the last
// call, one at a time; ArrowTable gives them as one table. Each read
// cursor keeps its own place.
//
// Where it begins is evaluated once, when the stream is streaming: at
// once for a cursor made while it is, else at the moment it next is. A
// connected stream is streaming when it is connected and its memory
// has every row its writer had committed when the connection was made
// (ConnectOptions.Backfill: the whole backfill). Before that a read
// cursor gives no row. It begins at the current row: the row after the
// newest one; for a cursor that waited, the live row, the writer's
// next row when the connection was made, so it gives every row
// committed from the connection on and not the rows from before it.
// ReadCursorOptions.FromOldest: at the oldest row in memory.
//
// Rows that the memory used again before this reader read them are
// counted in Lost. When the writer starts again (a new run), the read
// cursor goes on from the oldest row of the new run.
type ReadCursor struct {
	source     func() *ring.Ring
	fromOldest bool
	// started: where the cursor begins is evaluated (begin). The
	// reader's goroutine may evaluate it, at the moment the stream is
	// streaming; it writes ring and next before it sets started, and
	// not after. The program's goroutine reads them only when started
	// is set.
	started atomic.Bool
	ring    *ring.Ring
	next    int64
	lost    int64
}

// ReadCursorOptions says where a read cursor begins.
type ReadCursorOptions struct {
	// FromOldest begins at the oldest row in memory. False: at the
	// current row.
	FromOldest bool
}

// begin evaluates where the cursor begins, on the ring of a stream
// that is streaming. waited: the stream was not streaming when the
// cursor was made. The core has the rule (arrow_ring.h:
// ar_read_cursor_start).
func (c *ReadCursor) begin(r *ring.Ring, waited bool) {
	c.ring = r
	c.next = r.ReadCursorStart(c.fromOldest, waited, r.NewestSeq()+1)
	c.started.Store(true)
}

// current is the memory the read cursor reads now; nil while the
// stream was never streaming since the cursor was made, and between
// two runs of the writer.
func (c *ReadCursor) current() *ring.Ring {
	if !c.started.Load() {
		return nil
	}
	r := c.source()
	if r != c.ring {
		c.ring, c.next = r, 0
		if r != nil {
			// a new ring (the writer started again): from its oldest row
			c.next = r.OldestSeq()
		}
	}
	if r == nil {
		return nil
	}
	if oldest := r.OldestSeq(); oldest > c.next {
		c.lost += oldest - c.next
		c.next = oldest
	}
	return r
}

// Next answers the next row this read cursor has not given, and false
// when there is none yet.
func (c *ReadCursor) Next() (Row, bool) {
	r := c.current()
	if r == nil || c.next > r.NewestSeq() {
		return Row{}, false
	}
	row := Row{r, c.next}
	c.next++
	return row, true
}

// Lost is the count of rows this read cursor never gave, because the
// memory was used again before it reached them.
func (c *ReadCursor) Lost() int64 { return c.lost }

// ArrowTable gives the rows this read cursor has not given as one table, no
// copy, and moves past them. Release the table when done with it: it
// holds its rows in memory, and the writer waits for a table that
// holds the oldest rows of a full memory.
func (c *ReadCursor) ArrowTable(columns ...string) (arrow.Table, error) {
	r := c.current()
	if r == nil {
		return emptyTable(nil, columns)
	}
	hi := r.NewestSeq() + 1
	t, reached, err := tableOf(r, c.next, hi, columns)
	if err != nil {
		return nil, err
	}
	c.next = reached
	return t, nil
}

func emptyTable(schema *arrow.Schema, columns []string) (arrow.Table, error) {
	if schema == nil {
		schema = arrow.NewSchema(nil, nil)
	}
	return tableColumns(array.NewTableFromRecords(schema, nil), columns)
}

// tableOf is the rows [lo, hi) of r as one table, with no copy: the
// table pins exactly its rows until it is released. It also answers
// the row number after the table's last row.
func tableOf(r *ring.Ring, lo, hi int64, columns []string) (arrow.Table, int64, error) {
	if hi <= lo {
		t, err := emptyTable(r.Schema(), columns)
		return t, lo, err
	}
	rs, err := r.Pin(lo, hi)
	if err != nil {
		return nil, lo, err
	}
	if rs.Hi <= rs.Lo {
		rs.Release()
		t, err := emptyTable(r.Schema(), columns)
		return t, lo, err
	}
	recs, err := rs.Records()
	if err != nil {
		rs.Release()
		return nil, lo, err
	}
	reached := rs.Hi
	// the pin now lives exactly as long as the records do
	rs.Detach()
	schema := r.Schema()
	if len(recs) > 0 {
		schema = recs[0].Schema()
	}
	t := array.NewTableFromRecords(schema, recs)
	for _, rec := range recs {
		rec.Release() // the table holds them
	}
	out, err := tableColumns(t, columns)
	return out, reached, err
}

// tableColumns answers t with the named columns only, in the order
// given; every column when none is named. It takes t: the caller
// releases the answer only.
func tableColumns(t arrow.Table, columns []string) (arrow.Table, error) {
	if len(columns) == 0 {
		return t, nil
	}
	defer t.Release()
	fields := make([]arrow.Field, len(columns))
	cols := make([]arrow.Column, len(columns))
	for i, name := range columns {
		idx := t.Schema().FieldIndices(name)
		if len(idx) == 0 {
			return nil, fmt.Errorf("ArrowTable: the stream has no column %q", name)
		}
		fields[i] = t.Schema().Field(idx[0])
		cols[i] = *t.Column(idx[0])
	}
	return array.NewTable(arrow.NewSchema(fields, nil), cols, t.NumRows()), nil
}

// newestOf is the newest `rows` rows of r as one table.
func newestOf(r *ring.Ring, rows int64, columns []string) (arrow.Table, error) {
	if r == nil {
		return emptyTable(nil, columns)
	}
	hi := r.NewestSeq() + 1
	lo := r.OldestSeq()
	if rows < 0 {
		rows = 0
	}
	if hi-rows > lo {
		lo = hi - rows
	}
	t, _, err := tableOf(r, lo, hi, columns)
	return t, err
}

// MemoryState is what a stream holds in memory right now.
type MemoryState struct {
	Rows             int64 // committed rows readable from memory
	RowsOnlyInMemory int64 // of those, rows in no file yet, in the local dir or in the archive (0 for a connected stream)
	Capacity         int64 // rows the memory can hold
	LostRows         int64 // rows that left memory before they were written to a file; it never resets
}

func rowsIn(r *ring.Ring) int64 {
	if r == nil {
		return 0
	}
	newest := r.NewestSeq()
	if newest < 0 {
		return 0
	}
	return newest - r.OldestSeq() + 1
}

// ---- the read calls: the same on every stream -------------------------------

// NewestRow is the newest committed row, and false while there is none
// (and while a connected stream has no connection yet).
func (s *Stream) NewestRow() (Row, bool) { return newestRow(s.current()) }

// ReadCursor answers a read cursor on the stream's memory: the rows
// this program has not read yet.
//
// Where it begins is evaluated once, when the stream is streaming: at
// once when it is now, else at the moment it next is
// (ConnectionState().State == "streaming": connected, and the memory
// has the rows from before the connection that were asked for). Before
// that the cursor gives no row. With no options it begins at the
// current row: the rows committed, or received, from now on; for a
// cursor made before the stream was streaming, the rows committed from
// the connection on. ReadCursorOptions{FromOldest: true} begins at the
// oldest row in memory.
func (s *Stream) ReadCursor(o ...ReadCursorOptions) *ReadCursor {
	c := &ReadCursor{source: s.current}
	for _, one := range o {
		c.fromOldest = c.fromOldest || one.FromOldest
	}
	if s.feed != nil {
		s.feed.cursorMade(c) // now, or when the stream is streaming
	} else {
		c.begin(s.ring, false) // a stream this program writes: streaming
	}
	return c
}

// onlyInMemory is the count of committed rows not yet written to a file:
// all of them for a stream that writes none.
func (s *Stream) onlyInMemory() int64 {
	committed := s.ring.NewestSeq() + 1
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pw == nil || !s.pw.recording() {
		return committed - s.ring.OldestSeq()
	}
	n := committed - s.pw.wp.fileCursor()
	if n < 0 {
		n = 0
	}
	if held := committed - s.ring.OldestSeq(); n > held {
		n = held
	}
	return n
}

// ArrowTable gives the rows in memory that are not yet in a file as
// one table, no copy; on a stream that writes no files, and on a
// connected stream, every row in memory. columns names a subset.
// Release the table when done with it: it holds its rows in memory,
// and the writer waits for a table that holds the oldest rows of a
// full memory.
func (s *Stream) ArrowTable(columns ...string) (arrow.Table, error) {
	if s.feed != nil {
		r := s.current()
		if r == nil {
			return emptyTable(nil, columns)
		}
		t, _, err := tableOf(r, r.OldestSeq(), r.NewestSeq()+1, columns)
		return t, err
	}
	return newestOf(s.ring, s.onlyInMemory(), columns)
}

// ArrowTableNewest gives the newest `rows` rows in memory as one table
// (fewer when memory holds fewer), as ArrowTable does.
func (s *Stream) ArrowTableNewest(rows int64, columns ...string) (arrow.Table, error) {
	return newestOf(s.current(), rows, columns)
}

// lostRows is the count of rows the ring reused before they were written.
func (s *Stream) lostRows() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pw == nil {
		return 0
	}
	return s.pw.lost()
}

// MemoryState answers what the stream holds in memory right now.
func (s *Stream) MemoryState() MemoryState {
	if s.feed != nil {
		return s.feed.memoryState()
	}
	return MemoryState{Rows: rowsIn(s.ring), RowsOnlyInMemory: s.onlyInMemory(),
		Capacity: s.ringRows, LostRows: s.lostRows()}
}

// WaitConnected waits until a connected stream first streams: it is
// connected, the stream's columns are known, and its memory has the
// rows from before the connection that were asked for
// (ConnectOptions.Backfill: the whole backfill). It returns an error
// after timeout that says the state of the connection. A stream this
// program writes is there already: nil at once.
func (s *Stream) WaitConnected(timeout time.Duration) error {
	if s.feed == nil {
		return nil
	}
	_, err := s.feed.waitRing(timeout)
	return err
}

// ---- a connected stream's feed ----------------------------------------------

// current is the ring the feed has now: nil before its first
// connection.
func (a *feed) current() *ring.Ring {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ring
}

// memoryState answers what a connected stream holds in memory.
func (a *feed) memoryState() MemoryState {
	a.mu.Lock()
	out := a.out
	a.mu.Unlock()
	if out != nil { // the stream this reader writes in its output archive
		st := out.MemoryState()
		if a.current() == nil {
			// not streaming yet: the rows that are arriving are not shown
			st.Rows, st.RowsOnlyInMemory = 0, 0
		}
		return st
	}
	return MemoryState{Rows: rowsIn(a.current()), Capacity: a.capacity}
}
