#!/usr/bin/env python3
"""Generate grepvine/queries.dsl: one Grepvine query request per SearchBench query.

    python3 gen_queries.py > queries.dsl

The patterns are long because they reproduce ClickHouse's text-index semantics
(tokenizer splitByNonAlpha over lower(Body)) exactly on the document layout ./load
writes. Each line of a document is

    <unix nanos> <Body>

where Body is escaped so that it stays on one line: a backslash is stored as two
backslashes, a line feed as the two characters \\n and a carriage return as \\r.

Tokens. splitByNonAlpha splits on ASCII characters that are not letters or
digits; every other byte, UTF-8 included, belongs to a token. Here:

    SEP    one separator character            [^0-9A-Za-z\\x{80}-\\x{10FFFF}]
    TOK    one token character                [0-9A-Za-z\\x{80}-\\x{10FFFF}]

Escapes. The stored body is a sequence of units: an escape pair (\\\\, \\n or \\r,
each standing for a separator) or any other single character. Walking the body
unit by unit keeps a pattern from mistaking the n of an escaped line feed for
the start of a token:

    U      one unit                           (?:[^\\\\]|\\\\.)
    BU     one unit that is a separator       (?:SEP-but-not-backslash|\\\\.)

So a token T matches where

    PRE    the body up to a token boundary    (?:U*BU)?
    T      the token, each letter as [xX]: lower() folds ASCII only, while RE2's (?i)
           would also fold U+017F and U+212A into s and k
    RB     a separator or the end of line     (?:SEP|$)

and two tokens in a line, A before B, are joined by GAP = BU(?:U*BU)?, a run of
units that starts and ends on a separator. A phrase joins its tokens with BU+
(only separators between them). Every pattern starts with ^<nanos-pattern>␣ so
that it reads the body from its first unit and the leading nanoseconds never
count as a token; a time window replaces <nanos-pattern> with an exact decimal
range of the window's nanoseconds.

AND of k tokens is the alternation of their k! orders, written as a prefix tree
(2 and 4 tokens, and the 2-of-4 min-match of Q09). 8 tokens (Q05), negation,
BM25 top-k, fuzzy, proximity and joins are UNSUPPORTED.

Besides the request body (pattern, case_sensitive, output, filter, prefix,
delimiter) an entry carries fields only ./query reads:
    amount    page size (a query parameter, 1-200)
    sb_group  fold count groups: severity | scope | severity,scope | minute
    sb_order  count (count desc) | minute (minute asc) | time (Timestamp desc)
    sb_limit  rows to print
"""
import json
import re
import sys
from datetime import datetime, timezone

SEP = r'[^0-9A-Za-z\x{80}-\x{10FFFF}]'
SEPNB = r'[^0-9A-Za-z\\\x{80}-\x{10FFFF}]'
TOK = r'[0-9A-Za-z\x{80}-\x{10FFFF}]'
U = r'(?:[^\\]|\\.)'
BU = r'(?:' + SEPNB + r'|\\.)'
PRE = r'(?:' + U + r'*' + BU + r')?'
GAP = BU + r'(?:' + U + r'*' + BU + r')?'
PGAP = BU + r'+'
RB = r'(?:' + SEP + r'|$)'
ANY_NS = r'[0-9]+'

# --- token expressions ---------------------------------------------------------------------
# An "element" is a regex that starts and ends on a token character: a token or a phrase.


def ci(s):
    """ASCII-only case-insensitive literal, as ClickHouse's lower() (RE2's (?i) also folds U+017F and U+212A)."""
    return ''.join('[%s%s]' % (c, c.upper()) if c.isalpha() else c for c in s)


def tok(t):
    assert re.fullmatch(r'[a-z0-9]+', t), t
    return ci(t)


def phrase(text):
    return PGAP.join(tok(t) for t in text.split())


def alt(parts):
    return parts[0] if len(parts) == 1 else '(?:' + '|'.join(parts) + ')'


def all_orders(elements):
    """Every order of the elements (token or phrase regexes), joined by GAP, as a prefix tree."""
    assert all(not re.fullmatch(r'[a-z0-9]+', e) for e in elements), 'pass tok(t), not a raw token'
    if len(elements) == 1:
        return elements[0]
    return alt([e + GAP + all_orders(elements[:i] + elements[i + 1:]) for i, e in enumerate(elements)])


def body(expr, rb=True):
    """Pattern over the body: the element at a token boundary."""
    return PRE + expr + (RB if rb else '')


def line(body_pattern, ns=ANY_NS):
    return '^' + ns + ' ' + body_pattern


# --- time windows ----------------------------------------------------------------------------


def range_regex(lo, hi):
    """Regex matching exactly the decimal integers in [lo, hi], both with the same digit count."""
    a, b = str(lo), str(hi)
    assert len(a) == len(b) and lo <= hi

    def rec(a, b):
        if not a:
            return ''
        if a == b:
            return a
        if a[0] == b[0]:
            return a[0] + rec(a[1:], b[1:])
        n = len(a) - 1
        parts = []
        # a[0] followed by [a[1:], 99..9]
        lo_full = a[1:] == '0' * n
        hi_full = b[1:] == '9' * n
        first = int(a[0]) if not lo_full else None
        last = int(b[0]) if not hi_full else None
        mid_lo = int(a[0]) + (0 if lo_full else 1)
        mid_hi = int(b[0]) - (0 if hi_full else 1)
        if first is not None:
            parts.append(a[0] + rec(a[1:], '9' * n))
        if mid_lo <= mid_hi:
            d = str(mid_lo) if mid_lo == mid_hi else '[%d-%d]' % (mid_lo, mid_hi)
            parts.append(d + ('[0-9]{%d}' % n if n else ''))
        if last is not None:
            parts.append(b[0] + rec('0' * n, b[1:]))
        return alt(parts)

    return '(?:' + rec(a, b) + ')'


def ns_of(text):
    dt = datetime.strptime(text, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
    return int(dt.timestamp()) * 10**9


def window(start, end):
    """(nanos regex, minute filter) for ClickHouse's Timestamp BETWEEN start AND end (UTC)."""
    lo, hi = ns_of(start), ns_of(end)
    iso = lambda t: t.replace(' ', 'T') + 'Z'
    minute_floor = lambda t: t[:17] + '00'
    flt = "minute >= TIMESTAMP '%s' AND minute <= TIMESTAMP '%s'" % (iso(minute_floor(start)), iso(minute_floor(end)))
    return range_regex(lo, hi), flt


def andf(*parts):
    return ' AND '.join(p for p in parts if p)


# --- the 92 queries --------------------------------------------------------------------------

E, F = 'error', 'failed'
W6 = ('2025-09-23 00:00:00', '2025-09-23 06:00:00')
W30 = ('2025-09-23 00:00:00', '2025-09-23 00:30:00')
OR8 = ['payment', 'exception', 'refused', 'send', 'confirmation', 'email', 'expected', 'deadline']
FTPO = phrase('failed to place order')
CHARG = body(ci('charg'), rb=False)          # token starting with charg (regexp charg.*, prefix charg)
CONN = body(ci('conn'), rb=False)


def any_of(*ts):
    return alt([tok(t) for t in ts])


def count(pattern, flt=None):
    q = {'pattern': pattern, 'output': 'count'}
    if flt:
        q['filter'] = flt
    return q


def group(pattern, by, order=None, limit=None, flt=None):
    q = count(pattern, flt)
    q['delimiter'] = '/' if by == 'minute' else '//'   # '//' never occurs in a key: one group per document
    q['amount'] = 200
    q['sb_group'] = by
    if order:
        q['sb_order'] = order
    if limit:
        q['sb_limit'] = limit
    return q


def recent(body_pattern, w, flt=None, ordered=True):
    ns, wflt = window(*w)
    q = {'pattern': line(body_pattern, ns), 'filter': andf(flt, wflt),
         'amount': 100, 'sb_limit': 100}
    if ordered:
        q['sb_order'] = 'time'
    return q


def windowed_count(body_pattern, w, flt=None):
    ns, wflt = window(*w)
    return count(line(body_pattern, ns), andf(flt, wflt))


U_BM25 = 'UNSUPPORTED: top_k BM25 -- no ranking'
U_FUZZY = 'UNSUPPORTED: fuzzy -- no edit-distance matching in RE2'
U_JOIN = 'UNSUPPORTED: join -- no joins'


def queries():
    q = {}
    q[1] = count(line(body(tok(E))))
    q[2] = count(line(body(tok('payment'))))
    q[3] = count(line(body(all_orders([tok(F), tok('order')]))))
    q[4] = count(line(body(all_orders([tok(F), tok('charge'), tok('card'), tok('cache')]))))
    q[5] = 'UNSUPPORTED: AND of 8 tokens -- 40320 orders exceed the 8 KiB pattern limit'
    q[6] = count(line(body(any_of(E, F))))
    q[7] = count(line(body(any_of('connection', 'request', 'conversion', 'post'))))
    q[8] = count(line(body(any_of(*OR8))))
    pairs = [[a, b] for i, a in enumerate([E, F, 'charge', 'cache']) for b in [E, F, 'charge', 'cache'][i + 1:]]
    q[9] = count(line(body(alt([all_orders([tok(t) for t in p]) for p in pairs]))))
    q[10] = count(line(body(phrase('place order'))))
    q[11] = count(line(body(FTPO)))
    q[12] = count(line(body(phrase('post to email service expected 200 got 500'))))
    q[13] = 'UNSUPPORTED: proximity -- no slop matching'
    q[14] = count(line(body(alt([FTPO, tok('charge')]))))
    q[15] = count(line(body(all_orders([FTPO, tok('charge')]))))
    q[16] = count(line(CHARG))
    q[17] = count(line(body(ci('ord'), rb=False)))
    q[18] = count(line(CONN))
    q[19] = count(line(body(ci('c') + TOK + ci('che'))))
    q[20] = count(line(CONN))
    q[21] = count(line(CHARG))
    q[22] = q[23] = q[24] = U_FUZZY
    q[25] = count(line(CONN))
    q[26] = count(line(U + '*' + ci('tion') + RB))        # some token ends with tion
    q[27] = count(line(U + '*' + ci('nnec')))             # some token contains nnec
    q[28] = q[29] = 'UNSUPPORTED: negation -- RE2 has no negative lookaround'
    q[30] = windowed_count(body(tok(E)), W6)
    q[31] = windowed_count(body(tok(F)), W6, "service = 'frontend'")
    q[32] = windowed_count(body(any_of(*OR8)), W6)
    for i in range(33, 54):
        q[i] = U_BM25
    EF = line(body(any_of(E, F)))
    q[54] = group(EF, 'severity', 'count')
    q[55] = group(line(body(tok('charge'))), 'severity', 'count')
    q[56] = group(line(body(all_orders([tok(F), tok('order')]))), 'severity')
    q[57] = group(EF, 'scope', 'count', 20)
    q[58] = group(line(CHARG), 'scope', 'count', 20)
    q[59] = U_FUZZY
    q[60] = group(EF, 'scope')
    q[61] = group(line(body(tok(E))), 'minute', 'minute')
    q[62] = group(line(body(all_orders([tok(F), tok('order')]))), 'minute', 'minute')
    q[63] = group(line(body(FTPO)), 'minute', 'minute')
    q[64] = group(line(body(any_of(E, F, 'charge'))), 'minute', 'minute')
    q[65] = group(line(body(tok(E))), 'minute')
    q[66] = group(line(body(tok(F))), 'severity', 'count', flt="service = 'frontend'")
    q[67] = group(EF, 'severity,scope', 'count', 20)
    for base, ordered in ((68, True), (76, False)):
        o = ordered
        q[base + 0] = recent(body(all_orders([tok(F), tok('order')])), W30, "service = 'checkout'", o)
        q[base + 1] = recent(body(any_of(E, F, 'charge')), W30, 'severity_number >= 13', o)
        q[base + 2] = recent(body(tok(E)), W6, None, o)
        q[base + 3] = recent(body(FTPO), W6, None, o)
        q[base + 4] = recent(body(tok('charge')), W30, "service = 'payment'", o)
        q[base + 5] = recent('', W30, "service = 'cart'", o)
        q[base + 6] = recent(CHARG, W6, None, o)
        q[base + 7] = recent(body(any_of('connection', 'request', 'conversion')), W30, None, o)
    for i in range(84, 93):
        q[i] = U_JOIN
    return q


def main():
    here = __file__.rsplit('/', 1)[0] if '/' in __file__ else '.'
    tags = [l.rstrip('\n') for l in open(here + '/../clickhouse/queries.sql') if l.startswith('-- Q')]
    assert len(tags) == 92
    qs = queries()
    out = sys.stdout
    out.write('-- Grepvine query requests, generated by gen_queries.py (see its docstring for the\n'
              '-- token patterns). One JSON request per query; UNSUPPORTED lines are skipped.\n\n')
    for n, tag in enumerate(tags, 1):
        assert tag.startswith('-- Q%02d ' % n), tag
        out.write(tag + '\n')
        v = qs[n]
        if isinstance(v, dict):
            assert len(v['pattern']) <= 8192, (n, len(v['pattern']))
            out.write(json.dumps(v, ensure_ascii=False, separators=(', ', ': ')) + '\n')
        else:
            out.write(v + '\n')


if __name__ == '__main__':
    main()
