from http.client import HTTPConnection


def read_metrics(port: int) -> str:
    client = HTTPConnection("127.0.0.1", port, timeout=5)

    try:
        client.request("GET", "/metrics")
        response = client.getresponse()
        assert response.status == 200
        return response.read().decode()
    finally:
        client.close()
