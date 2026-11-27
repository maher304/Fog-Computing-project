from fastapi.testclient import TestClient
import main
import pytest


class MemoryRedis:
    def __init__(self): self.data = {}
    def get(self, key): return self.data.get(key)
    def setex(self, key, ttl, value): self.data[key] = value
    def delete(self, key): return int(self.data.pop(key, None) is not None)
    def close(self): pass


@pytest.fixture
def dev_client(monkeypatch):
    cache = MemoryRedis()
    test_db = main.Path(__file__).parent / f'.fog-test-{main.uuid.uuid4().hex}.db'
    monkeypatch.setattr(main, 'ENVIRONMENT', 'development')
    monkeypatch.setattr(main, 'ADMIN_AUTH_ENABLED', False)
    monkeypatch.setattr(main, 'ADMIN_TOKEN', '')
    monkeypatch.setattr(main, 'DATABASE_URL', '')
    monkeypatch.setattr(main, 'DB_PATH', test_db)
    monkeypatch.setattr(main, 'PEERS', [])
    monkeypatch.setattr(main, 'cache_client', cache)
    monkeypatch.setenv('REDIS_URL', '')
    try:
        with TestClient(main.app) as client:
            yield client, cache
    finally:
        test_db.unlink(missing_ok=True)

def test_health_and_products():
    with TestClient(main.app) as client:
        assert client.get('/health').status_code == 200
        result = client.get('/api/products/P100')
        assert result.status_code == 200
        assert result.json()['product']['id'] == 'P100'
        assert client.get('/api/products').json()['products']

def test_peer_request_rejects_bad_credentials():
    with TestClient(main.app) as client:
        response = client.post('/internal/peer/query', json={
            'requestId':'test', 'originNodeId':'FOG-X', 'targetNodeId':'',
            'resourceType':'product', 'resourceId':'P100', 'hopCount':1,
            'visitedNodes':['FOG-X']
        })
        assert response.status_code == 401

def test_metrics_exposed():
    with TestClient(main.app) as client:
        assert 'fog_requests_total' in client.get('/metrics').text

def test_postgres_initialization_takes_transaction_advisory_lock(monkeypatch):
    statements = []

    class FakeConnection:
        def __enter__(self): return self
        def __exit__(self, exc_type, exc, tb): return False
        def execute(self, query, params=None):
            statements.append((query, params))
            return self

    monkeypatch.setattr(main, 'DATABASE_URL', 'postgresql://test')
    monkeypatch.setattr(main, 'db_connect', FakeConnection)
    main.initialize_database()

    assert statements[0][0] == 'SELECT pg_advisory_xact_lock(%s)'
    assert statements[0][1] == (5066065822548190277,)
    assert statements[1][0].startswith('CREATE TABLE IF NOT EXISTS products')


def test_development_crud_works_without_admin_token_and_uses_cache(dev_client):
    client, cache = dev_client
    payload = {'id': 'P600', 'name': 'Fog Test Product', 'price': 600, 'stock': 10}

    created = client.post('/api/products', json=payload)
    assert created.status_code == 201
    assert created.json()['localCache'] == 'UPDATED'
    assert 'product:P600' in cache.data

    read = client.get('/api/products/P600')
    assert read.status_code == 200
    assert read.json()['source'] == 'LOCAL_CACHE'
    assert read.json()['product']['name'] == 'Fog Test Product'

    payload['price'] = 650
    payload['stock'] = 8
    updated = client.put('/api/products/P600', json=payload)
    assert updated.status_code == 200
    assert updated.json()['product']['price'] == 650
    assert client.get('/api/products/P600').json()['product']['stock'] == 8

    deleted = client.delete('/api/products/P600')
    assert deleted.status_code == 200
    assert 'product:P600' not in cache.data
    assert client.get('/api/products/P600').status_code == 404


def test_peer_cache_invalidation_still_requires_peer_token(dev_client, monkeypatch):
    client, cache = dev_client
    cache.setex('product:P600', 60, '{"id":"P600"}')
    monkeypatch.setattr(main, 'PEER_TOKEN', 'required-peer-secret')

    denied = client.post('/internal/cache/invalidate', json={'productId': 'P600'})
    assert denied.status_code == 401

    accepted = client.post(
        '/internal/cache/invalidate',
        json={'productId': 'P600'},
        headers={'Authorization': 'Bearer required-peer-secret'},
    )
    assert accepted.status_code == 200
    assert 'product:P600' not in cache.data


def test_swagger_documents_crud_without_auth_header():
    with TestClient(main.app) as client:
        schema = client.get('/openapi.json').json()
    for path, method in [('/api/products', 'post'), ('/api/products/{product_id}', 'get'), ('/api/products/{product_id}', 'put'), ('/api/products/{product_id}', 'delete')]:
        operation = schema['paths'][path][method]
        assert operation.get('summary')
        assert not any(p.get('name', '').lower() == 'authorization' for p in operation.get('parameters', []))
