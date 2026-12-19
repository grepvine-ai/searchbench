#!/usr/bin/env python3
"""Convert $SEARCHBENCH_DATA_DIR/part_*.parquet to gzip NDJSON batch records for `gv upload --records`.

    convert.py OUT_DIR                      writes OUT_DIR/records-NNNNN.ndjson.gz, prints totals as JSON

One document per (minute, ServiceName, SeverityText, SeverityNumber, ScopeName), cut into chunks of at
most GREPVINE_DOC_BYTES (default 4 MiB). Key:

    <inverted minute>/<ServiceName>/<SeverityText>/<ScopeName>/<SeverityNumber>.<chunk>

<inverted minute> is 9999999999 minus the minutes since the epoch, zero-padded to 10 digits, so keys sort
newest minute first. The name components are percent-encoded (`_` too), and an empty value is `_`, so no
component is empty and none holds `/`. SeverityNumber is part of the document because SeverityText does
not determine it in this corpus (`info` is 9 or 0), and the filter on severity_number must be exact.

Lines are `<unix nanos> <Body>`, newest first. Body is escaped to stay on one line: `\\` -> `\\\\`,
line feed -> `\\n`, carriage return -> `\\r` (gen_queries.py reads it back unit by unit).

Metadata: service, severity_text, scope (strings), severity_number (integer), minute (timestamp).

Rows are read in flushes of GREPVINE_FLUSH_ROWS (default 4,000,000). A group that spans flushes gets
another chunk; nothing assumes the input is sorted.
"""
import bisect
import glob
import gzip
import json
import os
import sys
from datetime import datetime, timezone
from urllib.parse import quote

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

MINUTE_NS = 60 * 10**9
INV = 9999999999
COLUMNS = ['Timestamp', 'ServiceName', 'SeverityText', 'SeverityNumber', 'ScopeName', 'Body']


def enc(value):
    """A key component for a value: percent-encoded, never empty, never `.` or `..`."""
    if value == '':
        return '_'
    s = quote(value, safe='').replace('_', '%5F')
    if s in ('.', '..'):
        s = s.replace('.', '%2E')
    return s


def minute_iso(minute):
    return datetime.fromtimestamp(minute * 60, tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def escape(body):
    for a, b in (('\\', '\\\\'), ('\n', '\\n'), ('\r', '\\r')):
        body = pc.replace_substring(body, a, b)
    return body


class Writer:
    def __init__(self, out_dir, doc_bytes):
        self.out_dir, self.doc_bytes = out_dir, doc_bytes
        self.seq = {}            # group -> next chunk number
        self.files = self.docs = self.rows = self.bytes = 0

    def flush(self, table):
        n = table.num_rows
        if n == 0:
            return
        ns = pc.cast(table['Timestamp'], pa.int64())
        minute = pc.divide(ns, MINUTE_NS)                      # integer division; timestamps are positive
        t = pa.table({
            'minute': minute,
            'svc': table['ServiceName'], 'sev': table['SeverityText'],
            'sevnum': pc.cast(table['SeverityNumber'], pa.int64()), 'scope': table['ScopeName'],
            'ns': ns,
            'line': pc.binary_join_element_wise(pc.cast(ns, pa.large_string()),
                                                escape(pc.cast(table['Body'], pa.large_string())),
                                                pa.scalar(' ', pa.large_string())),
        })
        keys = [('minute', 'descending'), ('svc', 'ascending'), ('sev', 'ascending'), ('scope', 'ascending'),
                ('sevnum', 'ascending'), ('ns', 'descending')]
        t = t.take(pc.sort_indices(t, sort_keys=keys))
        gcols = ['minute', 'svc', 'sev', 'sevnum', 'scope']
        # Group starts: rows whose group columns differ from the previous row.
        change = None
        for c in gcols:
            col = t[c].combine_chunks()
            d = pc.not_equal(col.slice(1), col.slice(0, n - 1))
            change = d if change is None else pc.or_(change, d)
        starts = [0] + [i + 1 for i in pc.indices_nonzero(change).to_pylist()] if n > 1 else [0]
        # Line ends in bytes (+1 for the line break), cumulative, to cut chunks.
        lines = t['line'].combine_chunks()
        cum = pc.cumulative_sum(pc.add(pc.binary_length(lines), 1)).to_pylist()
        bounds = []                                            # (start, end) of each document
        for gi, s in enumerate(starts):
            e = starts[gi + 1] if gi + 1 < len(starts) else n
            while s < e:
                base = cum[s - 1] if s else 0
                # Rows s..k-1 fit if cum[k-1] - base <= doc_bytes; always take at least one row.
                k = max(bisect.bisect_right(cum, base + self.doc_bytes, s, e), s + 1)
                bounds.append((s, k))
                s = k
        offsets = pa.array([b[0] for b in bounds] + [n], pa.int32())
        contents = pc.binary_join(pa.ListArray.from_arrays(offsets, lines),
                                  pa.scalar('\n', pa.large_string())).to_pylist()
        gvals = {c: t[c].take(pa.array([b[0] for b in bounds])).to_pylist() for c in gcols}
        path = os.path.join(self.out_dir, 'records-%05d.ndjson.gz' % self.files)
        with gzip.open(path + '.tmp', 'wt', encoding='utf-8', compresslevel=1) as f:
            for i, content in enumerate(contents):
                m, svc, sev, sevnum, scope = (gvals[c][i] for c in gcols)
                g = (m, svc, sev, sevnum, scope)
                chunk = self.seq.get(g, 0)
                self.seq[g] = chunk + 1
                key = '%010d/%s/%s/%s/%d.%06d' % (INV - m, enc(svc), enc(sev), enc(scope), sevnum, chunk)
                meta = {'service': svc, 'severity_text': sev, 'severity_number': sevnum, 'scope': scope,
                        'minute': {'type': 'timestamp', 'value': minute_iso(m)}}
                f.write(json.dumps({'key': key, 'content': content, 'metadata': meta}, ensure_ascii=False))
                f.write('\n')
                self.bytes += len(content.encode('utf-8'))
        os.replace(path + '.tmp', path)
        self.files += 1
        self.docs += len(contents)
        self.rows += n


def combine(batches):
    # Parts may differ in nullability (or other details of their schema); unify them.
    return pa.concat_tables([pa.Table.from_batches([b]) for b in batches], promote_options='permissive')


def main():
    out_dir = sys.argv[1]
    data_dir = os.environ['SEARCHBENCH_DATA_DIR']
    flush_rows = int(os.environ.get('GREPVINE_FLUSH_ROWS', '4000000'))
    doc_bytes = int(os.environ.get('GREPVINE_DOC_BYTES', str(4 << 20)))
    assert doc_bytes <= 16 << 20, 'a batch document holds at most 16 MiB'
    files = sorted(glob.glob(os.path.join(data_dir, 'part_*.parquet')))
    if not files:
        sys.exit('no part_*.parquet in %s' % data_dir)
    os.makedirs(out_dir, exist_ok=True)
    stale = glob.glob(os.path.join(out_dir, 'records-*.ndjson.gz*'))
    if stale:
        sys.exit('%s already holds records; remove them first' % out_dir)
    w = Writer(out_dir, doc_bytes)
    pending, rows = [], 0
    for path in files:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=65536, columns=COLUMNS):
            pending.append(batch)
            rows += batch.num_rows
            if rows >= flush_rows:
                w.flush(combine(pending))
                pending, rows = [], 0
                print('converted %d rows, %d documents' % (w.rows, w.docs), file=sys.stderr)
    if pending:
        w.flush(combine(pending))
    print(json.dumps({'rows': w.rows, 'documents': w.docs, 'files': w.files, 'content_bytes': w.bytes}))


if __name__ == '__main__':
    main()
