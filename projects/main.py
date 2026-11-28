from contextlib import asynccontextmanager
import asyncio
import json
import logging
import os
import sys
from datetime import datetime
from typing import Annotated, Any, Dict, List, Optional, Set
from fastapi.middleware.cors import CORSMiddleware
from dotenv import load_dotenv
from fastapi import (APIRouter, Depends, FastAPI, Header, HTTPException, Path,
                     Query, Request, status)
from fastapi.responses import JSONResponse, Response
from sqlalchemy.ext.asyncio import AsyncSession
from aiokafka import AIOKafkaProducer
from db.pg import AsyncSession, engine, get_db


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
SERVER_PORT = int(os.getenv("SERVER_PORT"))
KAFKA_TOPIC_EVENTS = os.getenv("KAFKA_TOPIC_EVENTS")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("🚀 Démarrage de l'application FastAPI...")

    # --- Initialisation du producteur Kafka ---
    logger.info("🔄 [4/7] Démarrage du producteur Kafka...")
    app.state.kafka_producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        request_timeout_ms=30000
    )
    await app.state.kafka_producer.start()
    logger.info("✅ [4/7] Producteur Kafka démarré.")

    # --- Point de passage au serveur FastAPI ---
    yield

    # ===================================================
    # 🛑 ARRÊT DE L'APPLICATION
    # ===================================================
    logger.info("🛑 Arrêt de l'application...")
    
    # --- Arrêt du producteur Kafka ---
    logger.info("Arrêt du producteur Kafka...")
    await app.state.kafka_producer.stop()
    logger.info("Producteur Kafka arrêté.")

    # --- Fermeture des connexions DB ---
    await engine.dispose()
    logger.info("Pool de connexions de la base de données fermé.")

    logger.info("🟢 Fermeture complète de l'application terminée.")
 


app = FastAPI(
    title="UX Experience Service API",
    description="An API to generate recommendations for grow User Experience.",
    version="1.0.0",
    docs_url="/docs",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)


origins = ["*"]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


#===============================Methodes==========================
# Dépendance pour injecter le producteur Kafka dans les endpoints
async def get_kafka_producer(request: Request) -> AIOKafkaProducer:
    return request.app.state.kafka_producer
#===============================Methodes==========================


@app.get("/")
async def root():
    return {"message": "Bienvenue sur API system 🚀"}
