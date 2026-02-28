from __future__ import annotations

import asyncio
import hashlib
import os
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from typing import Optional

import asyncpg
from fastapi import FastAPI, HTTPException, Query
from psycopg2.pool import PoolError, ThreadedConnectionPool

SYNC_DSN = os.getenv("SYNC_DSN", "postgresql://bench:bench@127.0.0.1:55432/benchdb")
ASYNC_DSN = os.getenv("ASYNC_DSN", "postgresql://bench:bench@127.0.0.1:55432/benchdb")

SYNC_POOL_MIN = int(os.getenv("SYNC_POOL_MIN", "1"))
SYNC_POOL_MAX = int(os.getenv("SYNC_POOL_MAX", "16"))
ASYNC_POOL_MIN = int(os.getenv("ASYNC_POOL_MIN", "1"))
ASYNC_POOL_MAX = int(os.getenv("ASYNC_POOL_MAX", "16"))

sync_pool: Optional[ThreadedConnectionPool] = None
async_pool: Optional[asyncpg.Pool] = None
sync_conn_gate: Optional[threading.BoundedSemaphore] = None


def cpu_heavy(iterations: int = 14_000, payload_size: int = 1024) -> str:
    data = b"x" * payload_size
    digest = data
    for i in range(iterations):
        digest = hashlib.sha256(digest + i.to_bytes(4, "little", signed=False)).digest()
    return digest.hex()


@contextmanager
def _sync_conn(wait_timeout_sec: float = 5.0):
    if sync_pool is None or sync_conn_gate is None:
        raise RuntimeError("sync pool is not initialized")

    acquired = sync_conn_gate.acquire(timeout=wait_timeout_sec)
    if not acquired:
        raise RuntimeError("sync pool gate timeout")

    conn = None
    try:
        for _ in range(3):
            try:
                conn = sync_pool.getconn()
                break
            except PoolError:
                time.sleep(0.005)
        if conn is None:
            raise RuntimeError("sync pool exhausted")
        yield conn
    finally:
        if conn is not None:
            sync_pool.putconn(conn)
        sync_conn_gate.release()


def _sync_fetch_user(user_id: int):
    with _sync_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, name, email FROM users WHERE id = %s",
                (user_id,),
            )
            row = cur.fetchone()
            return row


def _sync_search_users(term: str, limit: int):
    with _sync_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, name, email FROM users WHERE name ILIKE %s ORDER BY id LIMIT %s",
                (f"%{term}%", limit),
            )
            rows = cur.fetchall()
            return rows


@asynccontextmanager
async def lifespan(_: FastAPI):
    global sync_pool, async_pool, sync_conn_gate

    if SYNC_POOL_MIN < 1 or ASYNC_POOL_MIN < 1:
        raise RuntimeError("pool min must be >= 1")
    if SYNC_POOL_MAX < SYNC_POOL_MIN or ASYNC_POOL_MAX < ASYNC_POOL_MIN:
        raise RuntimeError("pool max must be >= pool min")

    sync_pool = ThreadedConnectionPool(
        minconn=SYNC_POOL_MIN,
        maxconn=SYNC_POOL_MAX,
        dsn=SYNC_DSN,
    )
    sync_conn_gate = threading.BoundedSemaphore(value=SYNC_POOL_MAX)
    async_pool = await asyncpg.create_pool(
        dsn=ASYNC_DSN,
        min_size=ASYNC_POOL_MIN,
        max_size=ASYNC_POOL_MAX,
    )

    try:
        yield
    finally:
        if async_pool is not None:
            await async_pool.close()
        if sync_pool is not None:
            sync_pool.closeall()
        sync_conn_gate = None


app = FastAPI(title="FastAPI Realworld Sync vs Async Benchmark App", lifespan=lifespan)


@app.get("/health")
def health() -> dict:
    return {"ok": True}


# --- DB point lookup ---
@app.get("/sync/db-user/{user_id}")
def sync_db_user(user_id: int):
    row = _sync_fetch_user(user_id)
    if row is None:
        raise HTTPException(status_code=404, detail="user not found")
    return {"id": row[0], "name": row[1], "email": row[2], "mode": "sync"}


@app.get("/async/db-user/{user_id}")
async def async_db_user(user_id: int):
    if async_pool is None:
        raise RuntimeError("async pool is not initialized")
    async with async_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, name, email FROM users WHERE id = $1",
            user_id,
        )
    if row is None:
        raise HTTPException(status_code=404, detail="user not found")
    return {"id": row["id"], "name": row["name"], "email": row["email"], "mode": "async"}


# --- DB search ---
@app.get("/sync/db-search")
def sync_db_search(
    q: str = Query("user_1", min_length=1, max_length=32),
    limit: int = Query(20, ge=1, le=100),
):
    rows = _sync_search_users(q, limit)
    return {
        "mode": "sync",
        "query": q,
        "count": len(rows),
        "items": [{"id": r[0], "name": r[1], "email": r[2]} for r in rows],
    }


@app.get("/async/db-search")
async def async_db_search(
    q: str = Query("user_1", min_length=1, max_length=32),
    limit: int = Query(20, ge=1, le=100),
):
    if async_pool is None:
        raise RuntimeError("async pool is not initialized")
    async with async_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, name, email FROM users WHERE name ILIKE $1 ORDER BY id LIMIT $2",
            f"%{q}%",
            limit,
        )
    return {
        "mode": "async",
        "query": q,
        "count": len(rows),
        "items": [{"id": r["id"], "name": r["name"], "email": r["email"]} for r in rows],
    }


# --- Mixed (DB + CPU) ---
@app.get("/sync/mixed")
def sync_mixed(
    user_id: int = Query(10_000, ge=1, le=50_000),
    iterations: int = Query(12_000, ge=100, le=500_000),
):
    row = _sync_fetch_user(user_id)
    if row is None:
        raise HTTPException(status_code=404, detail="user not found")
    h = cpu_heavy(iterations=iterations)
    return {
        "mode": "sync",
        "id": row[0],
        "name": row[1],
        "hash": h[:16],
    }


@app.get("/async/mixed")
async def async_mixed(
    user_id: int = Query(10_000, ge=1, le=50_000),
    iterations: int = Query(12_000, ge=100, le=500_000),
):
    if async_pool is None:
        raise RuntimeError("async pool is not initialized")
    async with async_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT id, name FROM users WHERE id = $1", user_id)
    if row is None:
        raise HTTPException(status_code=404, detail="user not found")
    h = cpu_heavy(iterations=iterations)
    return {
        "mode": "async",
        "id": row["id"],
        "name": row["name"],
        "hash": h[:16],
    }


@app.get("/async/mixed-offload")
async def async_mixed_offload(
    user_id: int = Query(10_000, ge=1, le=50_000),
    iterations: int = Query(12_000, ge=100, le=500_000),
):
    if async_pool is None:
        raise RuntimeError("async pool is not initialized")
    async with async_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT id, name FROM users WHERE id = $1", user_id)
    if row is None:
        raise HTTPException(status_code=404, detail="user not found")
    h = await asyncio.to_thread(cpu_heavy, iterations)
    return {
        "mode": "async_offload",
        "id": row["id"],
        "name": row["name"],
        "hash": h[:16],
    }
