from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, Field


# Целые рубли. Верхняя граница сохраняет точность среднего чека до копеек в JSON.
Amount = Annotated[int, Field(strict=True, ge=0, le=1_000_000_000_000)]


class CreateJob(BaseModel):
    amounts: list[Amount] = Field(min_length=1)


class SalesJob(CreateJob):
    id: UUID


class SalesSummary(BaseModel):
    orderCount: int
    revenue: int
    averageOrderValue: float


class JobCompleted(BaseModel):
    id: UUID
    result: SalesSummary
    completedAt: datetime
