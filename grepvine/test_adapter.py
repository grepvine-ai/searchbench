#!/usr/bin/env python3
"""Offline tests for the Grepvine adapter: queries.dsl, convert.py, ./query, rows.py and ./load.

    SEARCHBENCH_DATA_DIR=/data/otel_logs_100k python3 test_adapter.py

Needs pyarrow and google-re2 (the `re2` module: RE2 semantics, as the service uses). The data dir
holds a part_000.parquet smoke slice (lib/download-otel-logs with SEARCHBENCH_DATASET=otel_logs_100k).
Rows with awkward bodies (line breaks, backslashes, case, non-ASCII next to tokens, U+017F) and
timestamps on the window edges are added to it.

A local fake of the API (the query, objects:batch and index endpoints, as spec/openapi.json of
grepvine-cli describes them) serves the records convert.py writes, with short and empty pages to
exercise paging. Each supported query in queries.dsl then runs through the real ./query and is
checked against a Python reference of the ClickHouse queries (tokens = splitByNonAlpha over
lower(Body): runs of ASCII letters and digits and non-ASCII bytes). When `gv` is on PATH the records
go through the real ./load (gv upload --records) instead of being placed in the fake directly.

This checks the adapter against our model of the service, not the service: compare.sh does that.
"""
import gzip
import http.server
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import re2

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import gen_queries  # noqa: E402


# --- fake API ------------------------------------------------------------------------------------

# The metadata convert.py writes, with each field's literal type. A document whose field is missing or
# of another type never matches a comparison on it (gv's search reference), so a field or type typo in
# queries.dsl would silently count 0: the fake refuses it instead.
FIELDS = {'service': str, 'severity_text': str, 'scope': str, 'severity_number': int, 'minute': 'timestamp'}


def parse_filter(text):
    """The subset of the filter language queries.dsl uses: comparisons joined by AND."""
    if not text:
        return lambda m: True
    terms = []
    for part in text.split(' AND '):
        mt = re.fullmatch(r"(\w+) (>=|<=|=|!=|<|>) (?:'([^']*)'|TIMESTAMP '([^']*)'|(-?\d+))", part)
        assert mt, 'unsupported filter term: %r' % part
        field, op, s, ts, num = mt.groups()
        value = s if s is not None else ts if ts is not None else int(num)
        assert field in FIELDS, 'filter field %r is not metadata convert.py writes' % field
        want = FIELDS[field]
        assert (ts is not None) if want == 'timestamp' else (ts is None and type(value) is want), \
            'filter %r: literal type does not match metadata field %r' % (part, field)
        terms.append((field, op, value, ts is not None))

    def get(meta, field, is_ts):
        v = meta.get(field)
        if isinstance(v, dict):
            v = v['value']
        return v

    ops = {'=': lambda a, b: a == b, '!=': lambda a, b: a != b, '<': lambda a, b: a < b,
           '<=': lambda a, b: a <= b, '>': lambda a, b: a > b, '>=': lambda a, b: a >= b}

    def ok(meta):
        for field, op, value, is_ts in terms:
            v = get(meta, field, is_ts)
            if v is None or type(v) is not type(value):
                return False
            if not ops[op](v, value):
                return False
        return True
    return ok


class Fake:
    def __init__(self):
        self.docs = {}
        self.lock = threading.Lock()
        self.rng = random.Random(7)
        self.requests = 0

    def index(self):
        return {'id': '00000000-0000-0000-0000-000000000000', 'organization': 'o', 'name': 'i', 'state': 'ready',
                'document_count': len(self.docs),
                'content_bytes': sum(len(c.encode()) for c, _ in self.docs.values()),
                'optimization_progress_percent': 100, 'permissions': ['search']}

    def put_batch(self, body):
        results = []
        for line in body.decode().split('\n'):
            if line.strip():
                r = json.loads(line)
                assert set(r) <= {'key', 'content', 'metadata'}, r.keys()
                k = r['key']
                assert len(k.encode()) <= 1024 and all(c not in ('', '.', '..') for c in k.split('/')), k
                assert len(r['metadata']) <= 64
                self.docs[k] = (r['content'], r['metadata'])
                results.append({'key': k, 'revision': '1'})
        return {'results': results}

    def query(self, req, amount, page):
        assert set(req) <= {'pattern', 'mode', 'case_sensitive', 'whole_word', 'multiline', 'filter',
                            'lines_before', 'lines_after', 'output', 'prefix', 'delimiter'}, req.keys()
        assert len(req['pattern']) <= 8192
        assert 1 <= amount <= 200
        pat = req['pattern'] if req.get('case_sensitive', True) else '(?i)' + req['pattern']
        rx = re2.compile(pat)
        flt = parse_filter(req.get('filter'))
        prefix = req.get('prefix', '')
        keys = [k for k in sorted(self.docs, key=lambda k: k.encode()) if k.startswith(prefix)
                and flt(self.docs[k][1])]
        output = req.get('output', 'matches')
        state = json.loads(page) if page else {'doc': 0, 'line': 0, 'tr': 0, 'td': 0}
        if output == 'count':
            delim = req.get('delimiter')
            groups, res, ndocs, i = {}, 0, 0, state['doc']
            span = self.rng.randint(1, 40)             # documents a page covers
            while i < len(keys) and i < state['doc'] + span:
                k = keys[i]
                n = sum(1 for l in self.docs[k][0].split('\n') if rx.search(l))
                if n:
                    if delim:
                        rest = k[len(prefix):]
                        j = rest.find(delim)
                        g = prefix + (rest[:j + len(delim)] if j >= 0 else rest)
                        if g not in groups and len(groups) == amount:
                            break
                        e = groups.setdefault(g, [0, 0])
                        e[0] += n
                        e[1] += 1
                    res += n
                    ndocs += 1
                i += 1
            state = {'doc': i, 'line': 0, 'tr': state['tr'] + res, 'td': state['td'] + ndocs}
            more = i < len(keys)
            return {'results': [], 'count': {
                'results': res, 'documents': ndocs, 'total_results': state['tr'], 'total_documents': state['td'],
                'groups': [{'prefix': g, 'results': v[0], 'documents': v[1]} for g, v in sorted(groups.items())]},
                'pagination': {'has_next': more, 'next_page_id': json.dumps(state) if more else ''}}
        assert output == 'matches'
        # A page stops at amount results or at a "time budget" of examined lines, so it can be short or empty.
        want = self.rng.choice([1, max(1, amount // 3), amount])
        out, d, li, budget = [], state['doc'], state['line'], self.rng.choice([30, 500, 4000])
        while d < len(keys) and len(out) < want and budget:
            lines = self.docs[keys[d]][0].split('\n')
            while li < len(lines) and len(out) < want and budget:
                budget -= 1
                if rx.search(lines[li]):
                    out.append({'key': keys[d], 'revision': '1', 'line_number': li + 1, 'last_line_number': li + 1,
                                'text': lines[li], 'matches': [], 'text_truncated': False,
                                'matches_truncated': False})
                li += 1
            if li >= len(lines):
                d, li = d + 1, 0
        more = d < len(keys)
        return {'results': out, 'pagination': {'has_next': more,
                                               'next_page_id': json.dumps({'doc': d, 'line': li, 'tr': 0, 'td': 0}) if more else ''}}


def serve(fake):
    class H(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def reply(self, code, obj):
            data = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def authorized(self):
            if self.headers.get('Authorization') != 'Bearer test-key':
                self.reply(401, {'code': 'unauthenticated', 'reason': 'authentication', 'error': 'bad key'})
                return False
            return True

        def do_GET(self):
            if not self.authorized():
                return
            u = urlparse(self.path)
            if u.path == '/v1/organizations/o/indexes/i':
                return self.reply(200, fake.index())
            self.reply(404, {'code': 'not_found', 'reason': 'state', 'error': u.path})

        def do_POST(self):
            if not self.authorized():
                return
            u = urlparse(self.path)
            if self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
                body = b''
                while True:
                    size = int(self.rfile.readline().split(b';')[0], 16)
                    chunk = self.rfile.read(size)
                    self.rfile.readline()
                    if not size:
                        break
                    body += chunk
            else:
                body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            if self.headers.get('Content-Encoding') == 'gzip':
                body = gzip.decompress(body)
            q = parse_qs(u.query)
            with fake.lock:
                fake.requests += 1
                if u.path == '/v1/organizations/o/indexes/i/objects:batch':
                    return self.reply(200, fake.put_batch(body))
                if u.path == '/v1/organizations/o/indexes/i/query':
                    try:
                        return self.reply(200, fake.query(json.loads(body), int(q.get('amount', ['50'])[0]),
                                                          q.get('page', [''])[0]))
                    except re2.error as e:
                        return self.reply(400, {'code': 'invalid_pattern', 'reason': 'validation', 'error': str(e)})
            self.reply(404, {'code': 'not_found', 'reason': 'state', 'error': u.path})

    srv = http.server.ThreadingHTTPServer(('127.0.0.1', 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


# --- reference: the ClickHouse queries over the parquet rows -------------------------------------

SPLIT = re.compile(rb'[\x00-\x2f\x3a-\x40\x5b-\x60\x7b-\x7f]+')


def tokens(body):
    low = bytes(c + 32 if 65 <= c <= 90 else c for c in body.encode())
    return [t.decode() for t in SPLIT.split(low) if t]


def has_phrase(toks, words):
    n = len(words)
    return any(toks[i:i + n] == words for i in range(len(toks) - n + 1))


def ns_of(s):
    return gen_queries.ns_of(s)


W6 = (ns_of('2025-09-23 00:00:00'), ns_of('2025-09-23 06:00:00'))
W30 = (ns_of('2025-09-23 00:00:00'), ns_of('2025-09-23 00:30:00'))


def reference():
    """Query number -> (kind, function of a row giving match, extra)."""
    T = lambda r: r['toks']
    tok = lambda t: lambda r: t in T(r)
    allt = lambda *ts: lambda r: all(t in T(r) for t in ts)
    anyt = lambda *ts: lambda r: any(t in T(r) for t in ts)
    ph = lambda p: lambda r: has_phrase(T(r), p.split())
    starts = lambda p: lambda r: any(t.startswith(p) for t in T(r))
    win = lambda w: lambda r: w[0] <= r['ns'] <= w[1]
    AND = lambda *fs: lambda r: all(f(r) for f in fs)
    OR = lambda *fs: lambda r: any(f(r) for f in fs)
    svc = lambda s: lambda r: r['svc'] == s
    or8 = anyt('payment', 'exception', 'refused', 'send', 'confirmation', 'email', 'expected', 'deadline')
    ftpo = ph('failed to place order')
    ef = anyt('error', 'failed')
    q = {
        1: ('count', tok('error')), 2: ('count', tok('payment')), 3: ('count', allt('failed', 'order')),
        4: ('count', allt('failed', 'charge', 'card', 'cache')), 6: ('count', ef),
        7: ('count', anyt('connection', 'request', 'conversion', 'post')), 8: ('count', or8),
        9: ('count', lambda r: sum(t in T(r) for t in ('error', 'failed', 'charge', 'cache')) >= 2),
        10: ('count', ph('place order')), 11: ('count', ftpo),
        12: ('count', ph('post to email service expected 200 got 500')),
        14: ('count', OR(ftpo, tok('charge'))), 15: ('count', AND(ftpo, tok('charge'))),
        16: ('count', starts('charg')), 17: ('count', starts('ord')), 18: ('count', starts('conn')),
        19: ('count', lambda r: any(re.fullmatch('c.che', t) for t in T(r))),
        20: ('count', starts('conn')), 21: ('count', starts('charg')), 25: ('count', starts('conn')),
        26: ('count', lambda r: any(t.endswith('tion') for t in T(r))),
        27: ('count', lambda r: any('nnec' in t for t in T(r))),
        30: ('count', AND(tok('error'), win(W6))), 31: ('count', AND(svc('frontend'), tok('failed'), win(W6))),
        32: ('count', AND(or8, win(W6))),
        54: ('group', ef, ('sev',), 'count', None), 55: ('group', tok('charge'), ('sev',), 'count', None),
        56: ('group', allt('failed', 'order'), ('sev',), None, None),
        57: ('group', ef, ('scope',), 'count', 20), 58: ('group', starts('charg'), ('scope',), 'count', 20),
        60: ('group', ef, ('scope',), None, None),
        61: ('group', tok('error'), ('minute',), 'key', None), 62: ('group', allt('failed', 'order'), ('minute',), 'key', None),
        63: ('group', ftpo, ('minute',), 'key', None), 64: ('group', anyt('error', 'failed', 'charge'), ('minute',), 'key', None),
        65: ('group', tok('error'), ('minute',), None, None),
        66: ('group', AND(svc('frontend'), tok('failed')), ('sev',), 'count', None),
        67: ('group', ef, ('sev', 'scope'), 'count', 20),
    }
    rec = {0: AND(svc('checkout'), allt('failed', 'order'), win(W30)),
           1: AND(anyt('error', 'failed', 'charge'), lambda r: r['sevnum'] >= 13, win(W30)),
           2: AND(tok('error'), win(W6)), 3: AND(ftpo, win(W6)),
           4: AND(svc('payment'), tok('charge'), win(W30)), 5: AND(svc('cart'), win(W30)),
           6: AND(starts('charg'), win(W6)), 7: AND(anyt('connection', 'request', 'conversion'), win(W30))}
    for i, f in rec.items():
        q[68 + i] = ('recent', f, True)
        q[76 + i] = ('recent', f, False)
    return q


# --- data ------------------------------------------------------------------------------------------

TRICKY = [
    'foo\nerror here', 'foo\\nerror', 'foo\\\nerror', 'x\\\\nerror', 'a\\\\\\nerror', '\nnecessary', 'unnecessary',
    'connection\r\nrefused', 'ERROR upper', 'Error: x', 'errors only', 'error_code', 'éerror', 'errorü', 'ſend it',
    'send it', 'failed order', 'order failed', 'failed\norder', 'failed to place order', 'failed  to\tplace\n\norder',
    'failed to place orders', 'Failed To Place Order; charge', 'charge: failed to place order', 'failed-to-place-order',
    'charging', 'xcharg', 'cache cAche', 'c1che', 'c_che', 'cachee', 'cäche', 'Kache', 'card cache charge failed',
    'failed charge\ncard\\cache', 'post to email service expected 200 got 500', 'post to email service expected 200 got 5000',
    'error failed', 'charge cache', 'error\\', '\\', '', 'nnec', 'conn\u212a', 'exception\\', 'request\\\\conversion',
    'deadline exceeded', 'place order', 'place\\norder', 'order\\rfailed', 'failed \\r order', 'tion', 'motion.', 'tions',
    '1758607200000000000 error', '\u2028error', 'payment', 'charg\u00e9', 'ord', 'conn', 'charg',
]
EDGES = ['2025-09-22 23:59:59.999999999', '2025-09-23 00:00:00.000000000', '2025-09-23 00:00:00.000000001',
         '2025-09-23 00:29:59.999999999', '2025-09-23 00:30:00.000000000', '2025-09-23 00:30:00.000000001',
         '2025-09-23 03:17:42.123456789', '2025-09-23 05:59:59.999999999', '2025-09-23 06:00:00.000000000',
         '2025-09-23 06:00:00.000000001', '2025-09-23 06:00:59.999999999', '2025-09-23 07:00:00.000000000']
SERVICES = ['checkout', 'payment', 'cart', 'frontend', '', 'a_b', 'x/y', '.', 'ü svc']
SCOPES = ['', '_', 'io.opentelemetry', '..', '%41']
SEVS = [('info', 9), ('info', 0), ('warn', 13), ('error', 17), ('fatal', 21), ('trace', 1)]


def edge_ns(s):
    d, frac = s.split('.')
    return ns_of(d) + int(frac)


def synthetic():
    rng = random.Random(3)
    rows = []
    used = set()
    for i, body in enumerate(TRICKY * 6):
        while True:
            ns = edge_ns(rng.choice(EDGES)) + (0 if rng.random() < 0.3 else rng.randint(-50000, 50000) * 7)
            if ns not in used:
                break
        used.add(ns)
        sev, num = rng.choice(SEVS)
        rows.append({'Timestamp': ns, 'ServiceName': rng.choice(SERVICES), 'SeverityText': sev,
                     'SeverityNumber': num, 'ScopeName': rng.choice(SCOPES), 'Body': body})
    return rows


def write_synthetic(path, rows):
    t = pa.table({
        'Timestamp': pa.array([r['Timestamp'] for r in rows], pa.int64()).cast(pa.timestamp('ns', tz='UTC')),
        'ServiceName': [r['ServiceName'] for r in rows], 'SeverityText': [r['SeverityText'] for r in rows],
        'SeverityNumber': pa.array([r['SeverityNumber'] for r in rows], pa.uint8()),
        'ScopeName': [r['ScopeName'] for r in rows], 'Body': [r['Body'] for r in rows]})
    pq.write_table(t, path)


def read_rows(paths):
    rows = []
    for p in paths:
        t = pq.read_table(p, columns=['Timestamp', 'ServiceName', 'SeverityText', 'SeverityNumber', 'ScopeName', 'Body'])
        ns = t['Timestamp'].cast(pa.int64()).to_pylist()
        cols = {c: t[c].to_pylist() for c in ['ServiceName', 'SeverityText', 'SeverityNumber', 'ScopeName', 'Body']}
        for i, n in enumerate(ns):
            body = cols['Body'][i]
            rows.append({'ns': n, 'svc': cols['ServiceName'][i], 'sev': cols['SeverityText'][i],
                         'sevnum': cols['SeverityNumber'][i], 'scope': cols['ScopeName'][i], 'body': body,
                         'toks': set(tokens(body)), 'tokl': tokens(body)})
    for r in rows:              # has_phrase needs the token list; the rest a set
        r['toks'] = TokenView(r['toks'], r['tokl'])
    return rows


class TokenView(set):
    def __init__(self, s=(), lst=None):
        super().__init__(s)
        self.lst = lst

    def __getitem__(self, i):
        return self.lst[i]

    def __len__(self):
        return len(self.lst)


def has_phrase(toks, words):  # noqa: F811 (works on TokenView)
    lst = toks.lst if isinstance(toks, TokenView) else toks
    n = len(words)
    return any(lst[i:i + n] == words for i in range(len(lst) - n + 1))


def ts_text(ns):
    s, frac = divmod(ns, 10**9)
    return datetime.fromtimestamp(s, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S') + '.%09d' % frac


# --- a ClickHouse client stub for compare.sh -----------------------------------------------------

def ch_stub(argv):
    """`clickhouse client ... --query SQL`: answer from the reference, in JSONCompactEachRow."""
    import pickle
    sql = argv[argv.index('--query') + 1]
    if sql.strip() == 'SELECT 1':
        print(1)
        return 0
    base = sql.split(" SETTINGS session_timezone = 'UTC' FORMAT JSONCompactEachRow")[0]
    full = 'LIMIT 1000000' in base
    n = None
    for line in open(os.path.join(HERE, '..', 'clickhouse', os.environ.get('CH_QUERIES', 'queries.sql'))):
        if line.startswith('-- Q'):
            cur = int(line[4:6])
        elif line.strip().rstrip(';') == re.sub(r'LIMIT 1000000', 'LIMIT 100', base).strip():
            n = cur
    assert n is not None, sql
    with open(os.environ['CH_STUB_ROWS'], 'rb') as f:
        rows = pickle.load(f)
    spec = reference()[n]
    match = [r for r in rows if spec[1](r)]
    if spec[0] == 'count':
        out = [[str(len(match))]]
    elif spec[0] == 'group':
        by, order, limit = spec[2], spec[3], spec[4]
        sums = {}
        for r in match:
            k = (datetime.fromtimestamp(r['ns'] // 10**9 // 60 * 60, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S') + '.000000000',) \
                if by == ('minute',) else tuple(r[b] for b in by)
            sums[k] = sums.get(k, 0) + 1
        out = [list(k) + [str(v)] for k, v in sums.items()]
        if order == 'count':
            out.sort(key=lambda w: -int(w[-1]))
        elif order == 'key':
            out.sort()
        else:
            random.shuffle(out)
        out = out[:limit] if limit else out
    else:
        out = [[ts_text(r['ns']), r['svc'], r['sev'], r['body']] for r in match]
        if spec[2]:
            out.sort(key=lambda w: w[0], reverse=True)
        else:
            random.shuffle(out)
        out = out if full else out[:100]
    for row in out:
        print(json.dumps(row, ensure_ascii=False))
    print('0.001', file=sys.stderr)
    return 0


# --- tests -----------------------------------------------------------------------------------------

class Adapter(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        src = os.environ.get('SEARCHBENCH_DATA_DIR')
        if not src or not os.path.exists(os.path.join(src, 'part_000.parquet')):
            raise unittest.SkipTest('set SEARCHBENCH_DATA_DIR to a dir with a part_000.parquet smoke slice')
        cls.tmp = tempfile.mkdtemp()
        data = os.path.join(cls.tmp, 'data')
        os.makedirs(data)
        os.symlink(os.path.join(os.path.abspath(src), 'part_000.parquet'), os.path.join(data, 'part_000.parquet'))
        write_synthetic(os.path.join(data, 'part_001.parquet'), synthetic())
        cls.rows = read_rows([os.path.join(data, 'part_000.parquet'), os.path.join(data, 'part_001.parquet')])
        cls.fake = Fake()
        cls.srv = serve(cls.fake)
        cls.env = dict(os.environ, GREPVINE_URL='http://127.0.0.1:%d/v1' % cls.srv.server_address[1],
                       GREPVINE_API_KEY='test-key', GREPVINE_INDEX='o/i', SEARCHBENCH_DATA_DIR=data,
                       GREPVINE_PYTHON=sys.executable, GREPVINE_POLL_SECS='0', GREPVINE_DOC_BYTES='60000',
                       GREPVINE_FLUSH_ROWS='40000')
        if shutil.which('gv'):
            out = subprocess.run([os.path.join(HERE, 'load')], env=cls.env, capture_output=True, text=True)
            assert out.returncode == 0, out.stdout + out.stderr
            cls.loaded_by = 'load'
        else:
            rec = os.path.join(cls.tmp, 'records')
            subprocess.run([sys.executable, os.path.join(HERE, 'convert.py'), rec], env=cls.env, check=True,
                           capture_output=True)
            for f in sorted(os.listdir(rec)):
                cls.fake.put_batch(gzip.open(os.path.join(rec, f)).read())
            cls.loaded_by = 'convert.py'
        cls.queries = {}
        n = 0
        for line in open(os.path.join(HERE, 'queries.dsl')):
            if line.startswith('-- Q'):
                n = int(line[4:6])
            elif line.strip() and not line.startswith('--'):
                cls.queries[n] = line.rstrip('\n')

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def run_query(self, text):
        out = subprocess.run([os.path.join(HERE, 'query')], input=text + '\n', env=self.env, capture_output=True,
                             text=True)
        self.assertEqual(out.returncode, 0, out.stderr)
        err = out.stderr.strip().splitlines()
        self.assertRegex(err[-1], r'^\d+(\.\d+)?$')
        rows = [json.loads(l) for l in out.stdout.splitlines()]
        self.assertIn('SEARCHBENCH_ROWS=%d' % len(rows), out.stderr)
        return rows

    def test_dsl_shape(self):
        lines = [l.rstrip('\n') for l in open(os.path.join(HERE, 'queries.dsl'))]
        tags = [l for l in lines if l.startswith('-- Q')]
        ch = [l.rstrip('\n') for l in open(os.path.join(HERE, '..', 'clickhouse', 'queries.sql')) if l.startswith('-- Q')]
        self.assertEqual(tags, ch)
        body = [l for l in lines if l and not l.startswith('--')]
        self.assertEqual(len(body), 92)
        for l in body:
            if not l.startswith('UNSUPPORTED:'):
                q = json.loads(l)
                self.assertLessEqual(len(q['pattern']), 8192)
                re2.compile(q['pattern'])
        self.assertEqual(sorted(self.queries), list(range(1, 93)))

    def test_filters_match_metadata(self):
        for n, text in sorted(self.queries.items()):
            if not text.startswith('UNSUPPORTED'):
                parse_filter(json.loads(text).get('filter'))     # raises on a field or type typo
        with self.assertRaises(AssertionError):
            parse_filter("servce = 'cart'")
        with self.assertRaises(AssertionError):
            parse_filter("minute >= '2025-09-23T00:00:00Z'")
        meta = next(iter(self.fake.docs.values()))[1]
        self.assertEqual(set(meta), set(FIELDS))

    def test_load(self):
        docs = self.fake.docs
        self.assertEqual(sum(c.count('\n') + 1 for c, _ in docs.values()), len(self.rows), self.loaded_by)
        for k, (content, meta) in docs.items():
            self.assertLessEqual(len(content.encode()), 60000 + 20000)
            parts = k.split('/')
            self.assertEqual(len(parts), 5)
            lines = content.split('\n')
            ns = [int(l.split(' ', 1)[0]) for l in lines]
            self.assertEqual(ns, sorted(ns, reverse=True), k)
            self.assertEqual(9999999999 - int(parts[0]), ns[0] // (60 * 10**9))
            self.assertTrue(all(n // (60 * 10**9) == ns[0] // (60 * 10**9) for n in ns))
            self.assertEqual(set(meta), {'service', 'severity_text', 'severity_number', 'scope', 'minute'})

    def test_queries(self):
        ref = reference()
        failures = []
        for n, spec in sorted(ref.items()):
            text = self.queries[n]
            self.assertFalse(text.startswith('UNSUPPORTED'), n)
            got = self.run_query(text)
            kind, f = spec[0], spec[1]
            match = [r for r in self.rows if f(r)]
            if kind == 'count':
                want = [[len(match)]]
                ok = got == want
            elif kind == 'group':
                by, order, limit = spec[2], spec[3], spec[4]
                sums = {}
                for r in match:
                    if by == ('minute',):
                        k = (datetime.fromtimestamp(r['ns'] // 10**9 // 60 * 60, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),)
                    else:
                        k = tuple(r[b] for b in by)
                    sums[k] = sums.get(k, 0) + 1
                want = [list(k) + [v] for k, v in sums.items()]
                if order == 'count':
                    want.sort(key=lambda w: (-w[-1], w[:-1]))
                elif order == 'key':
                    want.sort()
                if limit:
                    want = want[:limit]
                ok = got == want if order else sorted(map(json.dumps, got)) == sorted(map(json.dumps, want))
            else:
                ordered = spec[2]
                rows = [[ts_text(r['ns']), r['svc'], r['sev'], r['body']] for r in match]
                if ordered:
                    rows.sort(key=lambda w: w[0], reverse=True)
                    want = rows[:100]
                    ok = got == want
                else:
                    want = rows
                    allr = set(map(json.dumps, rows))
                    ok = len(got) == min(100, len(rows)) and all(json.dumps(g) in allr for g in got)
            if not ok:
                failures.append('Q%02d: got %s... want %s...' % (n, json.dumps(got)[:300], json.dumps(want)[:300]))
        self.assertEqual(failures, [])

    def test_compare(self):
        import pickle
        stub = os.path.join(self.tmp, 'clickhouse')
        with open(stub, 'w') as f:
            f.write('#!/bin/sh\nexec %s %s --ch-stub "$@"\n' % (sys.executable, os.path.abspath(__file__)))
        os.chmod(stub, 0o755)
        with open(os.path.join(self.tmp, 'rows.pickle'), 'wb') as f:
            pickle.dump(self.rows, f)
        env = dict(self.env, CH_BACKEND='binary', CLICKHOUSE_BIN=stub, CH_STUB_ROWS=os.path.join(self.tmp, 'rows.pickle'))
        out = subprocess.run([os.path.join(HERE, 'compare.sh')], env=env, capture_output=True, text=True)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertIn('pass=54 fail=0 skip=38', out.stdout)
        # A wrong answer must FAIL: give Q01 the request of Q02.
        dsl = os.path.join(self.tmp, 'swapped.dsl')
        with open(dsl, 'w') as f:
            for line in open(os.path.join(HERE, 'queries.dsl')):
                f.write(self.queries[2] + '\n' if line.rstrip('\n') == self.queries[1] else line)
        out = subprocess.run([os.path.join(HERE, 'compare.sh'), '1', '2', '5'], env=dict(env, GV_QUERIES=dsl),
                             capture_output=True, text=True)
        self.assertEqual(out.returncode, 1, out.stdout + out.stderr)
        self.assertRegex(out.stdout, r'Q01 FAIL  count: clickhouse \d+, grepvine \d+')
        self.assertIn('Q02 PASS', out.stdout)
        self.assertIn('Q05 SKIP', out.stdout)

    def test_tricky_rows_matter(self):
        # The synthetic rows must actually exercise the edge cases the patterns guard against.
        ref = reference()
        tr = [r for r in self.rows if r['body'] in TRICKY]
        self.assertTrue(any(ref[1][1](r) for r in tr) and not all(ref[1][1](r) for r in tr))
        self.assertTrue(any(W6[1] == r['ns'] for r in self.rows))

    def test_unsupported(self):
        out = subprocess.run([os.path.join(HERE, 'query')], input='UNSUPPORTED: x\n', env=self.env,
                             capture_output=True, text=True)
        self.assertEqual(out.returncode, 0)
        self.assertEqual(out.stdout, '')

    def test_error_is_reported(self):
        out = subprocess.run([os.path.join(HERE, 'query')], input='{"pattern": "(", "output": "count"}\n',
                             env=self.env, capture_output=True, text=True)
        self.assertNotEqual(out.returncode, 0)
        self.assertIn('invalid_pattern', out.stderr)

    def test_check_and_stop(self):
        run = lambda s: subprocess.run([os.path.join(HERE, s)], env=self.env, capture_output=True, text=True).returncode
        self.assertEqual(run('start'), 0)
        self.assertEqual(run('check'), 0)
        self.assertEqual(run('stop'), 0)
        self.assertNotEqual(run('check'), 0)
        self.assertEqual(run('start'), 0)
        self.assertEqual(run('check'), 0)
        size = subprocess.run([os.path.join(HERE, 'data-size')], env=self.env, capture_output=True, text=True)
        self.assertGreater(int(size.stdout), 0)


class RangeRegex(unittest.TestCase):
    def test_exhaustive_small(self):
        rng = random.Random(1)
        for _ in range(500):
            w = rng.choice([1, 2, 3, 4])
            lo = rng.randint(10**(w - 1), 10**w - 1)
            hi = rng.randint(lo, 10**w - 1)
            rx = re2.compile('^' + gen_queries.range_regex(lo, hi) + '$')
            for x in range(10**(w - 1), 10**w):
                self.assertEqual(bool(rx.search(str(x))), lo <= x <= hi, (lo, hi, x))


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--ch-stub':
        sys.exit(ch_stub(sys.argv[2:]))
    unittest.main()
