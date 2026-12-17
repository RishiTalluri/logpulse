"""API router registry."""

from fastapi import APIRouter

from app.api.routes import admin, logs, search, system

api_router = APIRouter(prefix="/api/v1")
api_router.include_router(logs.router, tags=["Logs"])
api_router.include_router(search.router, tags=["Search"])
api_router.include_router(system.router, tags=["System & Monitoring"])
api_router.include_router(admin.router, tags=["Admin"])
