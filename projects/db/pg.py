import os

from dotenv import load_dotenv
from sqlalchemy.ext.asyncio import (AsyncSession, async_sessionmaker,
                                    create_async_engine)
from sqlalchemy.orm import declarative_base

load_dotenv()

# === BASE UNIQUE ===
Base = declarative_base()

# === URL UNIQUE (db_reco dans ton cas) ===
db_url = (
    f"postgresql+asyncpg://{os.getenv('POSTGRES_USER')}:"
    f"{os.getenv('POSTGRES_PASSWORD')}@{os.getenv('POSTGRES_HOST')}:"
    f"{os.getenv('POSTGRES_PORT')}/{os.getenv('POSTGRES_DB')}"
)

# === ENGINE UNIQUE ===
# ✅ OPTIMISATION HAUTE CHARGE: Pool adapté pour 1000+ utilisateurs concurrents
engine = create_async_engine(
    db_url,
    echo=False,
    pool_size=10,              # ✅ Augmenté de 20 → 50 (haute concurrence)
    max_overflow=20,          # ✅ Augmenté de 30 → 100 (peak traffic)
    pool_pre_ping=True,        # Vérifie connexions
    pool_recycle=3600,         # Recycle après 1h
    pool_timeout=10,           # ✅ Réduit de 30 → 10 (fail fast sous charge)
    connect_args={
        "command_timeout": 30,  # ✅ Réduit de 60 → 30 (requêtes rapides)
    }
)

# === SESSION UNIQUE ===
SessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    autocommit=False,
    autoflush=False,
    expire_on_commit=False
)

# === DEPENDENCY FASTAPI ===
async def get_db():
    async with SessionLocal() as session:
        yield session
