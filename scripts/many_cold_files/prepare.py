"""Makes the data for run.py, before the window: FILES daily files of one table, one for each day. python3 prepare.py FILES ROWS"""
import datetime, os, subprocess, sys
files, rows = int(sys.argv[1]), int(sys.argv[2]); out = os.path.dirname(os.path.abspath(__file__)) + '/data-%d-%d' % (files, rows)
assert not os.path.exists(out), out + ' is there already'
last = datetime.date(2024, 12, 31); sql = ["SET threads=2; SET TimeZone='UTC';"]
for i in range(files):
    d = last - datetime.timedelta(days=i); where = '%s/m/big/%s' % (out, d.strftime('%Y/%m/%d')); os.makedirs(where)
    sql.append("COPY (SELECT make_timestamp(%d + i * %d) AS time, i::BIGINT AS v, 'host' || (i %% 50) AS host FROM range(%d) t(i)) TO '%s/big_%s_000000_%d_b1_daily.parquet' (FORMAT parquet, COMPRESSION snappy);"
        % (int(datetime.datetime(d.year, d.month, d.day, tzinfo=datetime.timezone.utc).timestamp()) * 10**6, 86_400_000_000 // rows, rows, where, d.strftime('%Y%m%d'), i + 1))
subprocess.run(['duckdb'], input='\n'.join(sql), text=True, check=True, timeout=1500)
n = sum(f.endswith('.parquet') for _, _, fs in os.walk(out) for f in fs); assert n == files, n; print(out, n)
