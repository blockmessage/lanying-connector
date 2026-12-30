"""Read the current App policy for background operations, never a queued snapshot."""
import hashlib
import hmac
import logging
import os
import time

import requests


def policy(app_id):
    secret = os.getenv('LANYING_CONNECTOR_ACCESS_TOKEN')
    if not secret or not secret.strip():
        return {}
    endpoint = os.getenv('LANYING_BUTLER_ENDPOINT', 'https://butler.lanyingim.com').rstrip('/')
    timestamp = str(int(time.time()))
    signature = hmac.new(secret.encode(), f'seenical-region:{app_id}:{timestamp}'.encode(), hashlib.sha256)
    try:
        response = requests.post(f'{endpoint}/callback/seenical/region/{app_id}',
                                 headers={'X-Region-Time': timestamp, 'X-Region-Signature': signature.hexdigest()},
                                 timeout=5, allow_redirects=False)
        if response.status_code == 200:
            result = response.json()
            if isinstance(result, dict) and isinstance(result.get('allow_mainland'), bool):
                return result
    except (requests.RequestException, ValueError):
        pass
    logging.warning('Region policy unavailable | app_id=%s', app_id)
    return {}
