import os
import logging
import logging.handlers
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBearer

from app.config import settings
from app.auth.router import router as auth_router
from app.routers import members, attendance, payments, trainers, plans, analytics, dashboard

security = HTTPBearer()

def setup_logging():
    os.makedirs(settings.logs_path, exist_ok=True)
    handler = logging.handlers.RotatingFileHandler(
        os.path.join(settings.logs_path, "app.log"),
        maxBytes=10 * 1024 * 1024,
        backupCount=5,
    )
    handler.setFormatter(logging.Formatter(
        '{"time":"%(asctime)s","level":"%(levelname)s","name":"%(name)s","msg":"%(message)s"}'
    ))
    logging.getLogger().addHandler(handler)
    logging.getLogger().setLevel(logging.INFO)

@asynccontextmanager
async def lifespan(app: FastAPI):
    for path in [
        settings.bronze_path, settings.silver_path, settings.gold_path,
        settings.archive_path, settings.quarantine_path, settings.logs_path,
    ]:
        os.makedirs(path, exist_ok=True)
    setup_logging()
    yield

app = FastAPI(
    title="GymOS API",
    version="1.0.0",
    description="Gym Membership Management System",
    lifespan=lifespan
)

@app.get("/protected")
def protected(token=Depends(security)):
    return {"msg": "ok"}

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:8000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

static_dir = os.path.join(os.path.dirname(__file__), "static")
if os.path.exists(static_dir):
    app.mount("/static", StaticFiles(directory=static_dir), name="static")

api_prefix = "/api/v1"
app.include_router(auth_router, prefix=api_prefix)
app.include_router(members.router, prefix=api_prefix)
app.include_router(attendance.router, prefix=api_prefix)
app.include_router(payments.router, prefix=api_prefix)
app.include_router(trainers.router, prefix=api_prefix)
app.include_router(plans.router, prefix=api_prefix)
app.include_router(analytics.router, prefix=api_prefix)
app.include_router(dashboard.router)

@app.get("/health")
def health():
    return {"status": "ok", "service": "GymOS"}