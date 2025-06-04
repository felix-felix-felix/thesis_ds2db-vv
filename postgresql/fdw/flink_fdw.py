import time
import requests
from multicorn import ForeignDataWrapper
from urllib.parse import urljoin

class FlinkSQLFDW(ForeignDataWrapper):
    def __init__(self, options, columns):
        super().__init__(options, columns)
        self.gateway_url = options.get("gateway_url")
        self.statement = options.get("statement")
        self.session_id = options.get("session_handle")  # matches CLI-provided handle
        self.columns = columns

        if not self.gateway_url or not self.session_id or not self.statement:
            raise ValueError("gateway_url, session_handle, and statement must be provided")
        
        self.handle = self._submit_statement()

    def _submit_statement(self):
        url = f"{self.gateway_url}/v1/sessions/{self.session_id}/statements"
        resp = requests.post(url, json={"statement": self.statement})
        resp.raise_for_status()
        data = resp.json()

        if "operationHandle" not in data:
            raise RuntimeError(f"No operationHandle in response: {data}")
        self.handle = data["operationHandle"]
        return data["operationHandle"] 

    def _get_results(self, handle):
        base_url = f"{self.gateway_url}v1/sessions/{self.session_id}/operations/{handle}/result"
        i = 0
        max_len = 50
        url = f"{base_url}/{i}"
        out = []
        while i < max_len:
            res = requests.get(url)
            res.raise_for_status()
            data = res.json()

            status = data.get("status")
            if status == "finished":
                break
            elif status == "error":
                raise RuntimeError(f"Flink operation error: {data}")

# Add current page data
            out.extend(data.get("results", {}).get("data", []))

# Prepare next page URL if exists
            next_uri = data.get('nextResultUri')
            if not next_uri:
                break
            url = f"{self.gateway_url}{next_uri}"
            i += 1
            time.sleep(1)
        return out

    def execute(self, quals, columns):
        rows = self._get_results(self.handle)
        print("Fetched rows:", rows)  # Debug
        for row in rows:
            fields = row.get("fields", [])
            yield dict(zip(self.columns.keys(), fields))

