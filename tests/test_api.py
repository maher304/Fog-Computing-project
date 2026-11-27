from fastapi.testclient import TestClient
import main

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
