
import base64
import json
import os
import urllib.parse
import urllib.request


class ClickHouse:
    def __init__(self, url=None, user=None, password=None):
        self.url = url or os.environ.get("CLICKHOUSE_URL", "http://localhost:8123")
        user = user or os.environ.get("CLICKHOUSE_USER", "traffic")
        password = password or os.environ.get("CLICKHOUSE_PASSWORD", "traffic")
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}"}

    def _post(self, query, data=b""):
        url = f"{self.url}/?query={urllib.parse.quote(query)}"
        req = urllib.request.Request(url, data=data, method="POST", headers=self.headers)
        return urllib.request.urlopen(req, timeout=30).read().decode()

    def select(self, sql):
        out = self._post(sql + " FORMAT JSONEachRow")
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    def insert(self, table, rows):
        if not rows:
            return
        data = "\n".join(json.dumps(r) for r in rows).encode()
        self._post(f"INSERT INTO {table} FORMAT JSONEachRow", data)