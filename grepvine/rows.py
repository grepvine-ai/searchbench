#!/usr/bin/env python3
"""Turn the query pages ./query fetched into result rows, one JSON array per row.

    rows.py REQUEST_JSON PAGE_FILE...      (pages in order)

  count, no sb_group   [total_results] from the last page (final once has_next is false)
  sb_group minute      ["YYYY-MM-DD HH:MM:SS", count] per minute (delimiter `/`)
  sb_group severity / scope / severity,scope
                       [value(s)..., count]: the request counts each document on its own
                       (delimiter `//`, which no key holds) and the counts are summed here
                       by the key's SeverityText / ScopeName component
  matches              [Timestamp, ServiceName, SeverityText, Body]

sb_order: count (count descending, then key), minute (ascending), time (Timestamp descending);
none keeps key order. sb_limit keeps the first n rows. The row count goes to stderr as
SEARCHBENCH_ROWS=<n>.
"""
import json
import re
import sys
from datetime import datetime, timezone
from urllib.parse import unquote

INV = 9999999999


def dec(component):
    return '' if component == '_' else unquote(component)


def minute_text(inv):
    return datetime.fromtimestamp((INV - int(inv)) * 60, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')


def ts_text(ns):
    s, frac = divmod(ns, 10**9)
    return datetime.fromtimestamp(s, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S') + '.%09d' % frac


UNESCAPE = {'\\': '\\', 'n': '\n', 'r': '\r'}


def unescape(body):
    return re.sub(r'\\(.)', lambda m: UNESCAPE[m.group(1)], body)


def main():
    req = json.loads(sys.argv[1])
    pages = [json.load(open(p)) for p in sys.argv[2:]]
    group, order, limit = req.get('sb_group'), req.get('sb_order'), req.get('sb_limit')
    rows = []
    if req.get('output') == 'count' and not group:
        rows = [[pages[-1]['count']['total_results']]]
    elif group:
        sums = {}
        for page in pages:
            for g in page['count']['groups']:
                if group == 'minute':
                    k = (minute_text(g['prefix'].rstrip('/')),)
                else:
                    parts = g['prefix'].split('/')
                    sev, scope = dec(parts[2]), dec(parts[3])
                    k = {'severity': (sev,), 'scope': (scope,), 'severity,scope': (sev, scope)}[group]
                sums[k] = sums.get(k, 0) + g['results']
        rows = [list(k) + [v] for k, v in sums.items()]
        if order == 'count':
            rows.sort(key=lambda r: (-r[-1], r[:-1]))
        elif order == 'minute':
            rows.sort()
    else:
        found = []
        for page in pages:
            for r in page['results']:
                if r.get('text_truncated'):
                    print('warning: %s line %d was cut to 64 KiB' % (r['key'], r['line_number']), file=sys.stderr)
                ns, _, body = r['text'].partition(' ')
                parts = r['key'].split('/')
                found.append((int(ns), dec(parts[1]), dec(parts[2]), unescape(body)))
        if order == 'time':
            found.sort(key=lambda f: -f[0])
        rows = [[ts_text(ns), svc, sev, body] for ns, svc, sev, body in found]
    if limit:
        rows = rows[:limit]
    out = sys.stdout
    for r in rows:
        out.write(json.dumps(r, ensure_ascii=False) + '\n')
    print('SEARCHBENCH_ROWS=%d' % len(rows), file=sys.stderr)


if __name__ == '__main__':
    main()
