"""httpx.BaseTransport adapters backed by AcmeFake (zero network sockets)."""

from __future__ import annotations

import httpx

from api_connectors.vendors.acme.fake import AcmeFake


class AcmeTransport(httpx.BaseTransport):
    def __init__(self, fake: AcmeFake) -> None:
        self.fake = fake

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        status, hdrs, body = self.fake.handle_api(
            request.method,
            str(request.url),
            headers=dict(request.headers),
            body_bytes=request.content,
        )
        return httpx.Response(status_code=status, headers=hdrs, content=body)


class AcmeDownloadTransport(httpx.BaseTransport):
    def __init__(self, fake: AcmeFake) -> None:
        self.fake = fake

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        status, body = self.fake.handle_download(str(request.url), headers=dict(request.headers))
        return httpx.Response(status_code=status, content=body)
