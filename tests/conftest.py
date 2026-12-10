import asyncio
import sys

# psycopg 3 async requer SelectorEventLoop no Windows (ProactorEventLoop nao e suportado)
if sys.platform == "win32":

    def pytest_asyncio_loop_factories():
        return [asyncio.SelectorEventLoop]
