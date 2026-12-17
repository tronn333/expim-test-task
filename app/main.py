"""Expim — управленческая аналитика и складской учёт по методу FIFO.

FastAPI + SQLite (модуль sqlite3) + FIFO-движок списания партий.
Демо-данные заполняются автоматически при первом запуске.
"""

import sqlite3
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "expim.db"
INDEX_HTML = BASE_DIR / "index.html"


class InsufficientStockError(Exception):
    """Остатков на складе недостаточно для проведения продажи по FIFO."""


SCHEMA = """
CREATE TABLE IF NOT EXISTS purchase_batches (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_date    TEXT    NOT NULL,
    product       TEXT    NOT NULL,
    qty_initial   INTEGER NOT NULL,
    qty_remaining INTEGER NOT NULL,
    unit_cost     REAL    NOT NULL
);

CREATE TABLE IF NOT EXISTS sales (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    sale_date   TEXT    NOT NULL,
    marketplace TEXT    NOT NULL,
    product     TEXT    NOT NULL,
    qty         INTEGER NOT NULL,
    unit_price  REAL    NOT NULL,
    commission  REAL    NOT NULL DEFAULT 0,
    logistics   REAL    NOT NULL DEFAULT 0,
    ads         REAL    NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS fifo_allocations (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    sale_id       INTEGER NOT NULL REFERENCES sales(id),
    batch_id      INTEGER NOT NULL REFERENCES purchase_batches(id),
    qty_allocated INTEGER NOT NULL,
    unit_cost     REAL    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alloc_sale      ON fifo_allocations (sale_id);
CREATE INDEX IF NOT EXISTS idx_batches_product ON purchase_batches (product, batch_date, id);
"""

# (batch_date, product, qty, unit_cost)
DEMO_BATCHES = [
    ("2026-12-01", "Товар А", 1, 800.0),
    ("2026-12-03", "Товар А", 3, 1000.0),
    ("2026-12-04", "Товар Б", 5, 600.0),
]

# (sale_date, marketplace, product, qty, unit_price, commission, logistics, ads)
DEMO_SALES = [
    ("2026-12-05", "Ozon", "Товар А", 2, 1500.0, 300.0, 100.0, 150.0),
    ("2026-12-06", "WB",   "Товар А", 1, 1500.0, 150.0,  50.0, 100.0),
    ("2026-12-07", "Ozon", "Товар Б", 2, 1200.0, 240.0, 120.0,  80.0),
]

# Основной аналитический SQL-запрос с CTE: объединяет sales, fifo_allocations
# и purchase_batches, считая по каждой продаже выручку, себестоимость FIFO,
# расшифровку списания по партиям, расходы площадки, чистую прибыль и маржу.
REPORT_SQL = """
WITH sale_alloc AS (
    SELECT
        fa.sale_id,
        SUM(fa.qty_allocated * fa.unit_cost) AS fifo_cost,
        GROUP_CONCAT(
            fa.qty_allocated || ' шт. × ' ||
            CASE
                WHEN fa.unit_cost = CAST(fa.unit_cost AS INTEGER)
                THEN CAST(CAST(fa.unit_cost AS INTEGER) AS TEXT)
                ELSE CAST(fa.unit_cost AS TEXT)
            END ||
            ' ₽ (от ' || pb.batch_date || ')',
            ' + ' ORDER BY pb.batch_date ASC, pb.id ASC
        ) AS fifo_breakdown
    FROM fifo_allocations AS fa
    JOIN purchase_batches AS pb ON pb.id = fa.batch_id
    GROUP BY fa.sale_id
),
sale_fin AS (
    SELECT
        s.id,
        s.sale_date,
        s.marketplace,
        s.product,
        s.qty,
        s.unit_price,
        s.qty * s.unit_price AS revenue,
        COALESCE(a.fifo_cost, 0)       AS fifo_cost,
        COALESCE(a.fifo_breakdown, '') AS fifo_breakdown,
        s.commission,
        s.logistics,
        s.ads,
        s.commission + s.logistics + s.ads AS mp_expenses,
        s.qty * s.unit_price
            - COALESCE(a.fifo_cost, 0)
            - (s.commission + s.logistics + s.ads) AS net_profit
    FROM sales AS s
    LEFT JOIN sale_alloc AS a ON a.sale_id = s.id
)
SELECT
    id,
    sale_date,
    marketplace,
    product,
    qty,
    unit_price,
    revenue,
    fifo_cost,
    fifo_breakdown,
    commission,
    logistics,
    ads,
    mp_expenses,
    net_profit,
    ROUND(net_profit * 100.0 / NULLIF(revenue, 0), 2) AS margin_pct
FROM sale_fin
WHERE sale_date BETWEEN ? AND ?
ORDER BY sale_date ASC, id ASC
"""

def get_conn(db_path=DB_PATH):
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def create_schema(conn):
    conn.executescript(SCHEMA)


def apply_sale_fifo(conn, sale_id, product, qty):
    """Списывает qty единиц товара по FIFO и пишет аллокации в fifo_allocations.

    Партии выбираются строго в порядке `batch_date ASC, id ASC` среди записей
    с `qty_remaining > 0`. При нехватке остатков выбрасывает InsufficientStockError.
    """
    rows = conn.execute(
        "SELECT id, batch_date, qty_remaining, unit_cost "
        "FROM purchase_batches "
        "WHERE product = ? AND qty_remaining > 0 "
        "ORDER BY batch_date ASC, id ASC",
        (product,),
    ).fetchall()

    available = sum(r["qty_remaining"] for r in rows)
    if available < qty:
        raise InsufficientStockError(
            f"Недостаточно остатков по товару «{product}»: запрошено {qty} шт., доступно {available} шт."
        )

    remaining = qty
    allocations = []
    for row in rows:
        if remaining <= 0:
            break
        take = min(row["qty_remaining"], remaining)
        conn.execute(
            "UPDATE purchase_batches SET qty_remaining = qty_remaining - ? WHERE id = ?",
            (take, row["id"]),
        )
        conn.execute(
            "INSERT INTO fifo_allocations (sale_id, batch_id, qty_allocated, unit_cost) "
            "VALUES (?, ?, ?, ?)",
            (sale_id, row["id"], take, row["unit_cost"]),
        )
        allocations.append(
            {
                "batch_id": row["id"],
                "batch_date": row["batch_date"],
                "qty_allocated": take,
                "unit_cost": row["unit_cost"],
            }
        )
        remaining -= take
    return allocations


def seed_demo(conn):
    """Заполняет БД демо-данными и сразу проводит FIFO-списание по продажам."""
    for batch_date, product, qty, unit_cost in DEMO_BATCHES:
        conn.execute(
            "INSERT INTO purchase_batches (batch_date, product, qty_initial, qty_remaining, unit_cost) "
            "VALUES (?, ?, ?, ?, ?)",
            (batch_date, product, qty, qty, unit_cost),
        )
    for sale_date, marketplace, product, qty, unit_price, commission, logistics, ads in DEMO_SALES:
        cur = conn.execute(
            "INSERT INTO sales (sale_date, marketplace, product, qty, unit_price, commission, logistics, ads) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (sale_date, marketplace, product, qty, unit_price, commission, logistics, ads),
        )
        apply_sale_fifo(conn, cur.lastrowid, product, qty)


def reset_db(conn):
    """Удаляет и заново создаёт таблицы с исходными демо-данными."""
    conn.executescript(
        """
        DROP TABLE IF EXISTS fifo_allocations;
        DROP TABLE IF EXISTS sales;
        DROP TABLE IF EXISTS purchase_batches;
        """
    )
    create_schema(conn)
    seed_demo(conn)


def init_db(db_path=DB_PATH):
    """Создаёт схему и заполняет демо-данными, только если БД пустая."""
    conn = get_conn(db_path)
    try:
        with conn:
            create_schema(conn)
            empty = conn.execute("SELECT COUNT(*) FROM purchase_batches").fetchone()[0] == 0
            if empty:
                seed_demo(conn)
    finally:
        conn.close()


def _aggregate_products(rows):
    agg = {}
    for r in rows:
        a = agg.setdefault(
            r["product"],
            {"product": r["product"], "revenue": 0, "fifo_cost": 0,
             "mp_expenses": 0, "profit": 0, "qty_sold": 0},
        )
        a["revenue"] += r["revenue"]
        a["fifo_cost"] += r["fifo_cost"]
        a["mp_expenses"] += r["mp_expenses"]
        a["profit"] += r["net_profit"]
        a["qty_sold"] += r["qty"]
    result = list(agg.values())
    for a in result:
        a["margin_pct"] = round(a["profit"] * 100.0 / a["revenue"], 2) if a["revenue"] else 0.0
    result.sort(key=lambda x: x["profit"], reverse=True)
    return result


def _aggregate_marketplaces(rows):
    agg = {}
    for r in rows:
        a = agg.setdefault(
            r["marketplace"],
            {"marketplace": r["marketplace"], "revenue": 0, "commission": 0,
             "logistics": 0, "ads": 0, "mp_expenses": 0, "profit": 0},
        )
        a["revenue"] += r["revenue"]
        a["commission"] += r["commission"]
        a["logistics"] += r["logistics"]
        a["ads"] += r["ads"]
        a["mp_expenses"] += r["mp_expenses"]
        a["profit"] += r["net_profit"]
    result = list(agg.values())
    for a in result:
        a["margin_pct"] = round(a["profit"] * 100.0 / a["revenue"], 2) if a["revenue"] else 0.0
    result.sort(key=lambda x: x["mp_expenses"], reverse=True)
    return result


def compute_dashboard(conn, date_from=None, date_to=None):
    date_from = date_from or "0000-01-01"
    date_to = date_to or "9999-12-31"

    rows = [dict(r) for r in conn.execute(REPORT_SQL, (date_from, date_to)).fetchall()]
    for row in rows:
        if row["margin_pct"] is None:
            row["margin_pct"] = 0.0

    revenue = sum(r["revenue"] for r in rows)
    fifo_cost = sum(r["fifo_cost"] for r in rows)
    mp_expenses = sum(r["mp_expenses"] for r in rows)
    profit = sum(r["net_profit"] for r in rows)
    margin_pct = round(profit * 100.0 / revenue, 2) if revenue else 0.0

    stock_rows = [dict(r) for r in conn.execute(
        "SELECT product, SUM(qty_remaining) AS qty, SUM(qty_remaining * unit_cost) AS value "
        "FROM purchase_batches WHERE qty_remaining > 0 GROUP BY product ORDER BY product ASC"
    ).fetchall()]
    stock_value = round(sum(r["value"] for r in stock_rows), 2)

    batches = [dict(r) for r in conn.execute(
        "SELECT id, batch_date, product, qty_initial, qty_remaining, unit_cost, "
        "qty_remaining * unit_cost AS value "
        "FROM purchase_batches ORDER BY batch_date ASC, id ASC"
    ).fetchall()]

    return {
        "kpi": {
            "revenue": revenue,
            "fifo_cost": fifo_cost,
            "mp_expenses": mp_expenses,
            "profit": profit,
            "margin_pct": margin_pct,
            "stock_value": stock_value,
        },
        "products": _aggregate_products(rows),
        "marketplaces": _aggregate_marketplaces(rows),
        "stock": stock_rows,
        "sales": rows,
        "batches": batches,
    }


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield


app = FastAPI(title="Expim — управленческая аналитика и FIFO", lifespan=lifespan)


class BatchIn(BaseModel):
    batch_date: str
    product: str = Field(min_length=1)
    qty: int = Field(gt=0)
    unit_cost: float = Field(ge=0)


class SaleIn(BaseModel):
    sale_date: str
    marketplace: str = Field(min_length=1)
    product: str = Field(min_length=1)
    qty: int = Field(gt=0)
    unit_price: float = Field(ge=0)
    commission: float = Field(default=0.0, ge=0)
    logistics: float = Field(default=0.0, ge=0)
    ads: float = Field(default=0.0, ge=0)


@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse(INDEX_HTML.read_text(encoding="utf-8"))


@app.get("/api/dashboard")
def dashboard(date_from: str | None = None, date_to: str | None = None):
    conn = get_conn()
    try:
        return compute_dashboard(conn, date_from, date_to)
    finally:
        conn.close()


@app.post("/api/batches")
def add_batch(payload: BatchIn):
    conn = get_conn()
    try:
        with conn:
            cur = conn.execute(
                "INSERT INTO purchase_batches (batch_date, product, qty_initial, qty_remaining, unit_cost) "
                "VALUES (?, ?, ?, ?, ?)",
                (payload.batch_date, payload.product.strip(), payload.qty, payload.qty, payload.unit_cost),
            )
            new_id = cur.lastrowid
        return {"id": new_id, "status": "ok"}
    finally:
        conn.close()


@app.post("/api/sales")
def add_sale(payload: SaleIn):
    conn = get_conn()
    product = payload.product.strip()
    try:
        with conn:
            cur = conn.execute(
                "INSERT INTO sales (sale_date, marketplace, product, qty, unit_price, commission, logistics, ads) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (payload.sale_date, payload.marketplace.strip(), product, payload.qty,
                 payload.unit_price, payload.commission, payload.logistics, payload.ads),
            )
            sale_id = cur.lastrowid
            try:
                allocations = apply_sale_fifo(conn, sale_id, product, payload.qty)
            except InsufficientStockError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"id": sale_id, "status": "ok", "allocations": allocations}
    finally:
        conn.close()


@app.post("/api/reset")
def reset():
    conn = get_conn()
    try:
        with conn:
            reset_db(conn)
        return {"status": "ok"}
    finally:
        conn.close()


if __name__ == "__main__":
    import uvicorn

    init_db()
    uvicorn.run("app.main:app", host="127.0.0.1", port=8000, reload=True)
