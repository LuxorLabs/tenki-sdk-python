from __future__ import annotations

import inspect
from unittest.mock import AsyncMock, Mock

import pytest
from _fakes import FakeClientRPC, FakeControlRPC

from tenki_sandbox import AsyncClient, Client
from tenki_sandbox import sandbox as sync_sandbox
from tenki_sandbox.aio import sandbox as async_sandbox
from tenki_sandbox.aio.process import AsyncProcessStream
from tenki_sandbox.process import ProcessStream


class SDK:
    def __init__(self, asynchronous):
        self.asynchronous = asynchronous
        self.control = FakeControlRPC if asynchronous else FakeClientRPC
        self.module = async_sandbox if asynchronous else sync_sandbox
        self.mock = AsyncMock if asynchronous else Mock
        self.client = AsyncClient if asynchronous else Client
        self.stream = AsyncProcessStream if asynchronous else ProcessStream

    async def call(self, fn, *args, **kwargs):
        result = fn(*args, **kwargs)
        if inspect.isawaitable(result):
            return await result
        return result


@pytest.fixture(scope="module", params=[False, True], ids=["sync", "async"])
def sdk(request):
    return SDK(request.param)
