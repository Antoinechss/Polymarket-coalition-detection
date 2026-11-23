from common.params import ENDPOINT_URL
import requests

# --- RPC Endpoint call 
def rpc(method, params=[], url=ENDPOINT_URL, timeout=None):
    r = requests.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=timeout)
    response = r.json()
    if "error" in response: 
        raise RuntimeError(response['error'])
    return response['result']