from sqlalchemy.ext.asyncio import AsyncSession


class WriteSession(AsyncSession):
    pass


class ReadSession(AsyncSession):
    pass
