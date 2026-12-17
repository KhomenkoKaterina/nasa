"""ORM-моделі (SQLAlchemy): клас — таблиця, атрибут — колонка, об'єкт — рядок. Опис: docs/orm.md.

missions        — основна таблиця, у YugabyteDB розподілена за id;
agencies        — довідник агентств   }  маленькі звичайні таблиці
celestial_bodies — довідник тіл       }  (у YugabyteDB — звичайні таблиці).

Зв'язки «багато місій — одне агентство / тіло» описано на рівні ORM, без FOREIGN KEY у БД: розподілені таблиці не дозволяють
зовнішній ключ із розподіленої таблиці на звичайну, а перевірка ключа сповільнила б масовий запис.
Тому місія може мати агентство, якого немає в довіднику, — тоді mission.agency дорівнює None.
"""
from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, Integer, String, Text, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from domain.mission_dtos import AgencyDTO, CelestialBodyDTO, MissionDetailsDTO, MissionDTO


class Base(DeclarativeBase):
    pass


class AgencyRow(Base):
    __tablename__ = "agencies"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)   # те саме значення, що missions.agency_id
    name: Mapped[str] = mapped_column(String(255))
    country: Mapped[str] = mapped_column(String(64))

    def to_dto(self) -> AgencyDTO:
        return AgencyDTO(id=self.id, name=self.name, country=self.country)


class CelestialBodyRow(Base):
    __tablename__ = "celestial_bodies"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)   # те саме, що missions.celestial_body_id
    name: Mapped[str] = mapped_column(String(64))
    kind: Mapped[str] = mapped_column(String(64))

    def to_dto(self) -> CelestialBodyDTO:
        return CelestialBodyDTO(id=self.id, name=self.name, kind=self.kind)


class MissionRow(Base):
    __tablename__ = "missions"

    # Ключ розподілу YugabyteDB: хеш за id визначає tablet, на якому лежить рядок
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    name: Mapped[str] = mapped_column(String(255))
    type: Mapped[str] = mapped_column(String(32), index=True)
    status: Mapped[str] = mapped_column(String(32), index=True)
    agency_id: Mapped[str] = mapped_column(String(64), index=True)
    celestial_body_id: Mapped[str] = mapped_column(String(64), index=True)
    launch_year: Mapped[int] = mapped_column(Integer, index=True)
    description: Mapped[str] = mapped_column(Text, default="")
    report: Mapped[str] = mapped_column(Text, default="")
    # Час вставки (годинник БД). Map-reduce рахує лише рядки до моменту зрізу, щоб
    # пряме читання воркерів і перевірка через координатор бачили однакові дані
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    # foreign() показує ORM, яка сторона посилається, бо FOREIGN KEY у БД немає.
    # viewonly — зв'язок лише для читання; lazy="raise" — довідники завантажуються тільки явно (selectinload),
    # а не окремим прихованим запитом на кожну місію (проблема N+1)
    agency: Mapped[Optional[AgencyRow]] = relationship(
        primaryjoin="foreign(MissionRow.agency_id) == AgencyRow.id", viewonly=True, lazy="raise")
    celestial_body: Mapped[Optional[CelestialBodyRow]] = relationship(
        primaryjoin="foreign(MissionRow.celestial_body_id) == CelestialBodyRow.id", viewonly=True, lazy="raise")

    @classmethod
    def from_dto(cls, m: MissionDTO) -> "MissionRow":
        return cls(**m.model_dump())

    def to_dto(self) -> MissionDTO:
        return MissionDTO(id=self.id, name=self.name, type=self.type, status=self.status,
                          agency_id=self.agency_id, celestial_body_id=self.celestial_body_id,
                          launch_year=self.launch_year, description=self.description or "",
                          report=self.report or "")

    def to_details(self) -> MissionDetailsDTO:
        """Разом зі зв'язаними об'єктами; вони мають бути завантажені через selectinload."""
        return MissionDetailsDTO(**self.to_dto().model_dump(),
                                 agency=self.agency.to_dto() if self.agency else None,
                                 celestial_body=self.celestial_body.to_dto() if self.celestial_body else None)
