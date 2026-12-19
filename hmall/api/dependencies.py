from typing import Annotated

from fastapi import Depends, Path
from sqlalchemy.ext.asyncio import AsyncSession

from ..config.database import get_session

DatabaseSession = Annotated[AsyncSession, Depends(get_session)]
OrderID = Annotated[int, Path(gt=0, le=2**63 - 1)]
