"""Тесты ключевой бизнес-логики FIFO-учёта."""

import pytest

from app.main import (
    InsufficientStockError,
    apply_sale_fifo,
    compute_dashboard,
    create_schema,
    get_conn,
    seed_demo,
)


@pytest.fixture()
def conn():
    """Свежая in-memory БД с демо-данными и проведённым FIFO-списанием."""
    connection = get_conn(":memory:")
    create_schema(connection)
    seed_demo(connection)
    connection.commit()
    yield connection
    connection.close()


def test_demo_calculations(conn):
    """Точные расчёты на демо-данных и разбивка первой продажи по партиям."""
    data = compute_dashboard(conn, None, None)
    kpi = data["kpi"]

    assert kpi["revenue"] == 6900
    assert kpi["fifo_cost"] == 4000
    assert kpi["mp_expenses"] == 1290
    assert kpi["profit"] == 1610
    assert kpi["margin_pct"] == pytest.approx(round(1610 * 100 / 6900, 2))

    first = data["sales"][0]
    assert first["revenue"] == 3000
    assert first["fifo_cost"] == 1800
    assert first["fifo_breakdown"] == (
        "1 шт. × 800 ₽ (от 2026-12-01) + 1 шт. × 1000 ₽ (от 2026-12-03)"
    )


def test_stock_value(conn):
    """Стоимость товарных остатков после списаний по FIFO."""
    data = compute_dashboard(conn, None, None)
    stock = {row["product"]: row for row in data["stock"]}

    assert stock["Товар А"]["qty"] == 1
    assert stock["Товар А"]["value"] == 1000
    assert stock["Товар Б"]["qty"] == 3
    assert stock["Товар Б"]["value"] == 1800
    assert data["kpi"]["stock_value"] == 2800


def test_oversell_raises(conn):
    """Защита от продажи сверх остатка: ошибка и неизменность остатков."""
    with pytest.raises(InsufficientStockError) as exc_info:
        apply_sale_fifo(conn, sale_id=1, product="Товар А", qty=100)

    assert "Товар А" in str(exc_info.value)

    # Неудачная попытка не должна менять остатки и их стоимость.
    data = compute_dashboard(conn, None, None)
    assert data["kpi"]["stock_value"] == 2800
