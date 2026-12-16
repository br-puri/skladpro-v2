import random
import re
import psycopg2
import psycopg2.extras
import psycopg2.pool
import json
import io
import os
import smtplib
import ssl
import subprocess
import tempfile
import time
import uuid
from email.message import EmailMessage
from datetime import date, datetime, timedelta
from decimal import Decimal
import threading
from functools import wraps
from werkzeug.utils import secure_filename
from werkzeug.security import generate_password_hash, check_password_hash
from flask import Flask, render_template, request, redirect, url_for, flash, jsonify, send_file, session

app = Flask(__name__)


_ISO_DATE_RE = re.compile(r'^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2}))?')


def fmt_dmy(v, with_time=False):
    """Show a date as dd/mm/yy (the app's display format). Accepts date/datetime
    objects or ISO strings ('YYYY-MM-DD', optionally with a time); anything else
    (empty, a month like '2026-12', free text) is returned unchanged."""
    if v is None or v == '':
        return ''
    if isinstance(v, datetime):
        return v.strftime('%d/%m/%y %H:%M' if with_time else '%d/%m/%y')
    if isinstance(v, date):
        return v.strftime('%d/%m/%y')
    m = _ISO_DATE_RE.match(str(v).strip())
    if not m:
        return v
    out = f"{m.group(3)}/{m.group(2)}/{m.group(1)[2:]}"
    if with_time and m.group(4):
        out += f" {m.group(4)}:{m.group(5)}"
    return out


app.jinja_env.filters['dmy'] = fmt_dmy
app.secret_key = os.environ.get('SECRET_KEY', 'skladpro-secret-2026')
DATABASE_URL = os.environ.get('DATABASE_URL', '')
# Pooled so requests reuse an existing connection instead of paying a fresh
# TCP+TLS+auth round trip to the database on every request.
_db_pool = psycopg2.pool.ThreadedConnectionPool(
    1, 20, DATABASE_URL, cursor_factory=psycopg2.extras.RealDictCursor
) if DATABASE_URL else None
UPLOAD_FOLDER = os.path.join(os.path.dirname(__file__), 'static', 'uploads', 'products')
ALLOWED_EXTENSIONS = {'png', 'jpg', 'jpeg', 'webp', 'gif', 'avif'}

CHROME_PATH = os.environ.get('CHROME_PATH', '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome')

# One-time tokens for headless catalog rendering (no auth needed for the renderer)
_catalog_tokens: dict = {}

PUBLIC_ROUTES = {'login', 'static', 'catalog_render', 'invoice_pdf_public', 'catalog_public', 'catalog_public_pdf'}

@app.before_request
def require_login():
    if request.endpoint and request.endpoint not in PUBLIC_ROUTES:
        if not session.get('user_id'):
            return redirect(url_for('login', next=request.path))


def admin_required(f):
    """Allows admin OR editor. Used for create/edit actions.
    (Name kept for backward compatibility with existing route decorators.)"""
    @wraps(f)
    def decorated(*args, **kwargs):
        if session.get('role') not in ('admin', 'editor'):
            flash('Edit access required.', 'error')
            return redirect(url_for('dashboard'))
        return f(*args, **kwargs)
    return decorated


def superadmin_required(f):
    """Admin only. Used for deletes, user management and settings."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if session.get('role') != 'admin':
            flash('Admin access required.', 'error')
            return redirect(url_for('dashboard'))
        return f(*args, **kwargs)
    return decorated


@app.after_request
def write_audit(response):
    if (request.method not in ('GET', 'HEAD', 'OPTIONS')
            and session.get('user_id')
            and request.endpoint not in (None, 'static', 'logout')
            and response.status_code < 500):
        try:
            with get_db() as db:
                db.execute(
                    "INSERT INTO audit_log(ts,user_id,username,method,path,status) VALUES(%s,%s,%s,%s,%s,%s)",
                    (datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S'),
                     session['user_id'], session.get('username'),
                     request.method, request.path, response.status_code))
                db.commit()
        except Exception:
            pass
    return response


_default_wh_cache = {'id': None, 'doc_id': None, 'ts': 0}

@app.context_processor
def inject_defaults():
    # This runs on every single request. Querying it fresh each time means every
    # page load pays a DB round trip for a value that almost never changes —
    # cache it and only refresh every few minutes.
    now = time.time()
    if now - _default_wh_cache['ts'] > 300:
        with get_db() as db:
            wh, doc_wh = db.batch(
                ("SELECT id FROM warehouses WHERE LOWER(name) LIKE %s LIMIT 1", ('%brent%',)),
                # Sales, purchases and quotes default to the main "Warehouse" (not the Shop)
                "SELECT id FROM warehouses WHERE LOWER(TRIM(name)) = 'warehouse' ORDER BY id LIMIT 1")
        _default_wh_cache['id'] = wh[0]['id'] if wh else None
        _default_wh_cache['doc_id'] = doc_wh[0]['id'] if doc_wh else _default_wh_cache['id']
        _default_wh_cache['ts'] = now
    return {'default_wh_id': _default_wh_cache['id'], 'doc_wh_id': _default_wh_cache['doc_id']}


@app.context_processor
def inject_photo_url():
    def photo_url(photo):
        if not photo:
            return None
        if photo.startswith('http'):
            return photo
        return url_for('static', filename='uploads/products/' + photo)
    return {'photo_url': photo_url}


@app.context_processor
def inject_role_helpers():
    role = session.get('role')
    return {'can_edit': role in ('admin', 'editor'), 'is_admin': role == 'admin'}


def allowed_file(filename):
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS


# ── DB helpers ───────────────────────────────────────────────────────────────

_CONN_LOST = (psycopg2.OperationalError, psycopg2.InterfaceError)
_batch_type_cache = {}   # batch() SQL texts -> per-query {column: converter}


class _Db:
    """One request's database session.

    Every round trip to Neon costs ~100ms, so this avoids the ones that do no
    work: reads run in autocommit mode (no BEGIN/COMMIT trips), and the
    connection is switched into a normal transaction at the first write, so
    everything from the first write to commit stays atomic as before. Instead
    of pinging a pooled connection up front, a connection that turns out to be
    dead on the first statement is discarded and the statement retried on a
    fresh one -- safe because nothing has run on it yet.
    """
    def __init__(self):
        self._conn = self._checkout()
        self._used = False

    @staticmethod
    def _checkout():
        conn = _db_pool.getconn()
        if conn.closed:
            _db_pool.putconn(conn, close=True)
            conn = _db_pool.getconn()
        conn.autocommit = True
        return conn

    def __enter__(self):
        return self

    def __exit__(self, exc, *_):
        try:
            if exc:
                self._conn.rollback()
            else:
                self._conn.commit()
        except psycopg2.Error:
            _db_pool.putconn(self._conn, close=True)
            return
        _db_pool.putconn(self._conn)

    def execute(self, sql, params=None):
        is_read = sql.lstrip()[:6].upper() == 'SELECT'
        for attempt in range(3):
            if not is_read and self._conn.autocommit:
                self._conn.autocommit = False   # first write: open a transaction
            try:
                cur = self._conn.cursor()
                cur.execute(sql, params or ())
                self._used = True
                return cur
            except _CONN_LOST:
                if self._used or not self._conn.closed or attempt == 2:
                    raise
                _db_pool.putconn(self._conn, close=True)
                self._conn = self._checkout()

    def batch(self, *queries):
        """Run several read-only SELECTs in ONE round trip; returns one list of
        row dicts per query, in order. Each query is either an SQL string or a
        (sql, params) pair. Rows travel back as JSON; JSON writes a whole-number
        REAL as 20 rather than 20.0, so the result column types are looked up
        once per distinct batch (cached) and those values converted back, giving
        exactly what separate execute() calls would return."""
        parts = []
        for q in queries:
            sql, params = (q, None) if isinstance(q, str) else q
            parts.append((sql, list(params or ())))
        has_params = any(p for _, p in parts)
        sqls, all_params = [], []
        for sql, params in parts:
            # literal % must be escaped once any query brings params
            sqls.append(sql.replace('%', '%%') if has_params and not params else sql)
            all_params += params
        key = tuple(sqls)
        convs = _batch_type_cache.get(key)
        if convs is None:
            convs = self._batch_column_types(sqls, all_params)
            _batch_type_cache[key] = convs
        cols = ", ".join(f"(SELECT COALESCE(json_agg(_q{i}), '[]'::json) FROM ({sql}) _q{i}) AS r{i}"
                         for i, sql in enumerate(sqls))
        row = self.execute("SELECT " + cols, all_params).fetchone()
        out = []
        for i, conv in enumerate(convs):
            rows = row[f'r{i}']
            if conv:
                for r in rows:
                    for name, fn in conv.items():
                        v = r.get(name)
                        if v is not None:
                            r[name] = fn(v)
            out.append(rows)
        return out

    def _batch_column_types(self, sqls, params):
        """{column: converter} per query for float/numeric result columns.
        LIMIT 0 means no subquery actually runs; only the column types come back."""
        sel = ", ".join(f'NULL AS "__batch_sep_{i}", _q{i}.*' for i in range(len(sqls)))
        frm = ", ".join(f"({sql}) _q{i}" for i, sql in enumerate(sqls))
        cur = self.execute(f"SELECT {sel} FROM {frm} LIMIT 0", params)
        convs = []
        for col in cur.description:
            if col.name.startswith('__batch_sep_'):
                convs.append({})
            elif col.type_code in (700, 701):          # real, double precision
                convs[-1][col.name] = float
            elif col.type_code == 1700:                # numeric
                convs[-1][col.name] = lambda v: Decimal(str(v))
        return convs

    def commit(self):
        self._conn.commit()

    def rollback(self):
        self._conn.rollback()


def get_db():
    return _Db()


def init_db():
    with get_db() as db:
        db.execute("""CREATE TABLE IF NOT EXISTS warehouses (
            id       SERIAL PRIMARY KEY,
            name     TEXT NOT NULL,
            location TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS products (
            id          SERIAL PRIMARY KEY,
            sku         TEXT DEFAULT '',
            barcode     TEXT DEFAULT '',
            name        TEXT NOT NULL,
            category    TEXT DEFAULT '',
            unit        TEXT DEFAULT 'pcs',
            cost        REAL DEFAULT 0,
            price       REAL DEFAULT 0,
            min_stock   REAL DEFAULT 0,
            description TEXT DEFAULT '',
            in_catalog  INTEGER DEFAULT 1
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS catalog_tokens (
            token      TEXT PRIMARY KEY,
            expires_at DOUBLE PRECISION NOT NULL
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS catalog_category_order (
            category   TEXT PRIMARY KEY,
            sort_order INTEGER DEFAULT 0
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS catalog_subcategory_order (
            category    TEXT,
            subcategory TEXT,
            sort_order  INTEGER DEFAULT 0,
            PRIMARY KEY (category, subcategory)
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS catalog_product_order (
            product_id INTEGER PRIMARY KEY,
            sort_order INTEGER DEFAULT 0
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS stock (
            product_id   INTEGER REFERENCES products(id) ON DELETE CASCADE,
            warehouse_id INTEGER REFERENCES warehouses(id) ON DELETE CASCADE,
            qty          REAL DEFAULT 0,
            PRIMARY KEY (product_id, warehouse_id)
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS contacts (
            id           SERIAL PRIMARY KEY,
            name         TEXT NOT NULL,
            type         TEXT DEFAULT 'customer',
            company      TEXT DEFAULT '',
            vat_number   TEXT DEFAULT '',
            phone        TEXT DEFAULT '',
            email        TEXT DEFAULT '',
            address      TEXT DEFAULT '',
            city         TEXT DEFAULT '',
            postcode     TEXT DEFAULT '',
            country      TEXT DEFAULT '',
            balance      REAL DEFAULT 0,
            discount_pct REAL DEFAULT 0,
            currency     TEXT DEFAULT 'GBP',
            notes        TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS contact_history (
            id         SERIAL PRIMARY KEY,
            contact_id INTEGER REFERENCES contacts(id) ON DELETE CASCADE,
            event_date TEXT NOT NULL,
            event_type TEXT DEFAULT 'note',
            "desc"     TEXT NOT NULL
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS purchases (
            id           SERIAL PRIMARY KEY,
            num          TEXT NOT NULL,
            doc_date     TEXT NOT NULL,
            supplier     TEXT NOT NULL,
            supplier_id  INTEGER REFERENCES contacts(id),
            warehouse_id INTEGER REFERENCES warehouses(id),
            subtotal     REAL DEFAULT 0,
            total        REAL DEFAULT 0,
            tax_pct      REAL DEFAULT 0,
            tax_amount   REAL DEFAULT 0,
            currency     TEXT DEFAULT 'GBP',
            status       TEXT DEFAULT 'received',
            notes        TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS purchase_items (
            id          SERIAL PRIMARY KEY,
            purchase_id INTEGER REFERENCES purchases(id) ON DELETE CASCADE,
            product_id  INTEGER REFERENCES products(id),
            qty         REAL DEFAULT 0,
            price       REAL DEFAULT 0
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS sales (
            id          SERIAL PRIMARY KEY,
            num         TEXT NOT NULL,
            doc_date    TEXT NOT NULL,
            customer    TEXT NOT NULL,
            customer_id INTEGER REFERENCES contacts(id),
            subtotal    REAL DEFAULT 0,
            total       REAL DEFAULT 0,
            discount    REAL DEFAULT 0,
            tax_pct     REAL DEFAULT 0,
            tax_amount  REAL DEFAULT 0,
            currency    TEXT DEFAULT 'GBP',
            status      TEXT DEFAULT 'pending',
            notes       TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS invoice_tokens (
            token      TEXT PRIMARY KEY,
            sale_id    INTEGER NOT NULL REFERENCES sales(id) ON DELETE CASCADE,
            expires_at DOUBLE PRECISION NOT NULL
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS sale_items (
            id           SERIAL PRIMARY KEY,
            sale_id      INTEGER REFERENCES sales(id) ON DELETE CASCADE,
            product_id   INTEGER REFERENCES products(id),
            warehouse_id INTEGER REFERENCES warehouses(id),
            qty          REAL DEFAULT 0,
            price        REAL DEFAULT 0,
            discount_pct REAL DEFAULT 0
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS transfers (
            id           SERIAL PRIMARY KEY,
            doc_date     TEXT NOT NULL,
            from_wh_id   INTEGER REFERENCES warehouses(id),
            to_wh_id     INTEGER REFERENCES warehouses(id),
            product_id   INTEGER REFERENCES products(id),
            qty          REAL DEFAULT 0,
            notes        TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS writeoffs (
            id           SERIAL PRIMARY KEY,
            num          TEXT NOT NULL,
            doc_date     TEXT NOT NULL,
            warehouse_id INTEGER REFERENCES warehouses(id),
            reason       TEXT DEFAULT '',
            total_cost   REAL DEFAULT 0,
            notes        TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS writeoff_items (
            id          SERIAL PRIMARY KEY,
            writeoff_id INTEGER REFERENCES writeoffs(id) ON DELETE CASCADE,
            product_id  INTEGER REFERENCES products(id),
            qty         REAL DEFAULT 0,
            cost        REAL DEFAULT 0
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS inventory_counts (
            id           SERIAL PRIMARY KEY,
            num          TEXT NOT NULL,
            doc_date     TEXT NOT NULL,
            warehouse_id INTEGER REFERENCES warehouses(id),
            status       TEXT DEFAULT 'draft',
            notes        TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS inventory_count_items (
            id         SERIAL PRIMARY KEY,
            count_id   INTEGER REFERENCES inventory_counts(id) ON DELETE CASCADE,
            product_id INTEGER REFERENCES products(id),
            qty_system REAL DEFAULT 0,
            qty_actual REAL DEFAULT 0
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS transactions (
            id         SERIAL PRIMARY KEY,
            doc_date   TEXT NOT NULL,
            type       TEXT DEFAULT 'income',
            method     TEXT DEFAULT 'cash',
            "desc"     TEXT NOT NULL,
            amount     REAL DEFAULT 0,
            currency   TEXT DEFAULT 'GBP',
            contact_id INTEGER REFERENCES contacts(id),
            contact    TEXT DEFAULT '',
            ref_doc    TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS exchange_rates (
            id         SERIAL PRIMARY KEY,
            currency   TEXT NOT NULL,
            rate       REAL NOT NULL,
            set_date   TEXT NOT NULL,
            fetched_at TEXT
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS ttns (
            id        SERIAL PRIMARY KEY,
            num       TEXT NOT NULL,
            doc_date  TEXT NOT NULL,
            sender    TEXT DEFAULT '',
            receiver  TEXT DEFAULT '',
            carrier   TEXT DEFAULT '',
            ref_doc   TEXT DEFAULT '',
            status    TEXT DEFAULT 'in_transit',
            notes     TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS discounts (
            id         SERIAL PRIMARY KEY,
            name       TEXT NOT NULL,
            type       TEXT DEFAULT 'percent',
            value      REAL DEFAULT 0,
            applies_to TEXT DEFAULT 'all',
            active     INTEGER DEFAULT 1
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS settings (
            key   TEXT PRIMARY KEY,
            value TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS categories (
            id          SERIAL PRIMARY KEY,
            name        TEXT NOT NULL,
            description TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS quotes (
            id          SERIAL PRIMARY KEY,
            num         TEXT NOT NULL,
            doc_date    TEXT NOT NULL,
            expiry_date TEXT DEFAULT '',
            customer    TEXT NOT NULL,
            customer_id INTEGER REFERENCES contacts(id),
            subtotal    REAL DEFAULT 0,
            total       REAL DEFAULT 0,
            discount    REAL DEFAULT 0,
            tax_pct     REAL DEFAULT 0,
            tax_amount  REAL DEFAULT 0,
            currency    TEXT DEFAULT 'GBP',
            status      TEXT DEFAULT 'draft',
            notes       TEXT DEFAULT ''
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS quote_items (
            id           SERIAL PRIMARY KEY,
            quote_id     INTEGER REFERENCES quotes(id) ON DELETE CASCADE,
            product_id   INTEGER REFERENCES products(id),
            warehouse_id INTEGER REFERENCES warehouses(id),
            qty          REAL DEFAULT 0,
            price        REAL DEFAULT 0,
            discount_pct REAL DEFAULT 0
        )""")
        for col, dflt in [('company','""'), ('vat_number','""'), ('address2','""'), ('city','""'), ('postcode','""'), ('country','""')]:
            try:
                db.execute(f"ALTER TABLE contacts ADD COLUMN IF NOT EXISTS {col} TEXT DEFAULT ''")
            except Exception:
                db.rollback()
        try:
            db.execute("ALTER TABLE sales ADD COLUMN IF NOT EXISTS archived INTEGER DEFAULT 0")
        except Exception:
            db.rollback()
        try:
            db.execute("ALTER TABLE sales ADD COLUMN IF NOT EXISTS paid INTEGER DEFAULT 0")
        except Exception:
            db.rollback()
        try:
            db.execute("ALTER TABLE sales ADD COLUMN IF NOT EXISTS delivery_charge REAL DEFAULT 0")
        except Exception:
            db.rollback()
        try:
            db.execute("ALTER TABLE sales ADD COLUMN IF NOT EXISTS delivery_method TEXT DEFAULT ''")
        except Exception:
            db.rollback()
        try:
            db.execute("ALTER TABLE sale_items ADD COLUMN IF NOT EXISTS product_name_snap TEXT DEFAULT ''")
        except Exception:
            db.rollback()
        try:
            db.execute("ALTER TABLE sale_items ADD COLUMN IF NOT EXISTS cost REAL DEFAULT 0")
        except Exception:
            db.rollback()
        try:
            db.execute("ALTER TABLE credit_notes ADD COLUMN IF NOT EXISTS tax_pct REAL DEFAULT 0")
        except Exception:
            db.rollback()
        try:
            db.execute("ALTER TABLE credit_notes ADD COLUMN IF NOT EXISTS tax_amount REAL DEFAULT 0")
        except Exception:
            db.rollback()
        for col in ["photo TEXT DEFAULT ''", 'length REAL DEFAULT 0', 'width REAL DEFAULT 0',
                    'height REAL DEFAULT 0', 'weight REAL DEFAULT 0', 'cbm REAL DEFAULT 0',
                    'carton_qty REAL DEFAULT 0', "subcategory TEXT DEFAULT ''",
                    "subsubcategory TEXT DEFAULT ''",
                    'ctn_price REAL DEFAULT 0',
                    "china_price REAL DEFAULT 0", "china_currency TEXT DEFAULT 'RMB'"]:
            try:
                db.execute(f"ALTER TABLE products ADD COLUMN IF NOT EXISTS {col}")
            except Exception:
                db.rollback()
        for col in ['discount REAL DEFAULT 0', 'paid INTEGER DEFAULT 0']:
            try:
                db.execute(f"ALTER TABLE purchases ADD COLUMN IF NOT EXISTS {col}")
            except Exception:
                db.rollback()
        try:
            db.execute("ALTER TABLE categories ADD COLUMN IF NOT EXISTS parent_id INTEGER DEFAULT NULL")
        except Exception:
            db.rollback()
        # Category names are unique *per parent*, not globally — so the same
        # sub-subcategory name (e.g. "Windproof") can exist under different
        # parents. Drop the old global UNIQUE(name) and use partial indexes:
        # top-level names stay unique; child names unique only within a parent.
        try:
            db.execute("ALTER TABLE categories DROP CONSTRAINT IF EXISTS categories_name_key")
            db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS categories_name_toplevel
                          ON categories(name) WHERE parent_id IS NULL""")
            db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS categories_name_per_parent
                          ON categories(name, parent_id) WHERE parent_id IS NOT NULL""")
        except Exception:
            db.rollback()
        db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id       SERIAL PRIMARY KEY,
                username TEXT NOT NULL UNIQUE,
                password TEXT NOT NULL,
                role     TEXT DEFAULT 'admin'
            )
        """)
        db.commit()
        db.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS display_name TEXT DEFAULT ''")
        db.execute("""
            CREATE TABLE IF NOT EXISTS audit_log (
                id         SERIAL PRIMARY KEY,
                ts         TEXT NOT NULL,
                user_id    INTEGER,
                username   TEXT,
                method     TEXT,
                path       TEXT,
                status     INTEGER
            )
        """)
        db.execute("""CREATE TABLE IF NOT EXISTS credit_notes (
                id          SERIAL PRIMARY KEY,
                num         TEXT NOT NULL,
                doc_date    TEXT NOT NULL,
                sale_id     INTEGER REFERENCES sales(id),
                customer    TEXT NOT NULL,
                customer_id INTEGER REFERENCES contacts(id),
                warehouse_id INTEGER REFERENCES warehouses(id),
                total       REAL DEFAULT 0,
                status      TEXT DEFAULT 'draft',
                notes       TEXT DEFAULT '',
                created_at  TEXT
            )""")
        db.execute("""CREATE TABLE IF NOT EXISTS credit_note_items (
                id             SERIAL PRIMARY KEY,
                credit_note_id INTEGER NOT NULL REFERENCES credit_notes(id),
                product_id     INTEGER REFERENCES products(id),
                qty            REAL NOT NULL,
                price          REAL NOT NULL,
                product_name   TEXT DEFAULT ''
            )""")
        db.execute("""CREATE TABLE IF NOT EXISTS debit_notes (
                id           SERIAL PRIMARY KEY,
                num          TEXT NOT NULL,
                doc_date     TEXT NOT NULL,
                purchase_id  INTEGER REFERENCES purchases(id),
                supplier     TEXT NOT NULL,
                supplier_id  INTEGER REFERENCES contacts(id),
                warehouse_id INTEGER REFERENCES warehouses(id),
                total        REAL DEFAULT 0,
                status       TEXT DEFAULT 'draft',
                notes        TEXT DEFAULT '',
                created_at   TEXT
            )""")
        db.execute("""CREATE TABLE IF NOT EXISTS debit_note_items (
                id            SERIAL PRIMARY KEY,
                debit_note_id INTEGER NOT NULL REFERENCES debit_notes(id),
                product_id    INTEGER REFERENCES products(id),
                qty           REAL NOT NULL,
                price         REAL NOT NULL,
                product_name  TEXT DEFAULT ''
            )""")
        db.execute("""CREATE TABLE IF NOT EXISTS supplier_orders (
                id          SERIAL PRIMARY KEY,
                num         TEXT NOT NULL,
                doc_date    TEXT NOT NULL,
                supplier    TEXT DEFAULT '',
                supplier_id INTEGER REFERENCES contacts(id),
                notes       TEXT DEFAULT '',
                status      TEXT DEFAULT 'draft'
            )""")
        db.execute("""CREATE TABLE IF NOT EXISTS supplier_order_items (
                id           SERIAL PRIMARY KEY,
                order_id     INTEGER NOT NULL REFERENCES supplier_orders(id) ON DELETE CASCADE,
                name         TEXT DEFAULT '',
                article      TEXT DEFAULT '',
                photo        TEXT DEFAULT '',
                cbm          REAL DEFAULT 0,
                ctns         REAL DEFAULT 0,
                pcs_per_ctn  REAL DEFAULT 0
            )""")
        db.execute("""CREATE TABLE IF NOT EXISTS invoice_payments (
                id           SERIAL PRIMARY KEY,
                sale_id      INTEGER NOT NULL REFERENCES sales(id),
                payment_date TEXT NOT NULL,
                amount       REAL NOT NULL,
                method       TEXT DEFAULT 'bank',
                notes        TEXT DEFAULT '',
                created_at   TEXT
            )""")
        db.execute("""CREATE TABLE IF NOT EXISTS payment_reminders (
                id      SERIAL PRIMARY KEY,
                sale_id INTEGER REFERENCES sales(id),
                sent_at TEXT NOT NULL,
                sent_to TEXT NOT NULL
            )""")
        db.commit()
        # Migrations — safe to run on existing DBs
        try:
            db.execute("ALTER TABLE exchange_rates ADD COLUMN IF NOT EXISTS fetched_at TEXT")
            db.commit()
        except Exception:
            db.rollback()
        # Invoice payment <-> Finance entry link. transaction_id is the bank/cash
        # entry the money sits in; linked=1 means the entry existed first and was
        # attached later (unlinking keeps it), linked=0 means the payment created it.
        try:
            db.execute("ALTER TABLE invoice_payments ADD COLUMN IF NOT EXISTS transaction_id INTEGER")
            db.execute("ALTER TABLE invoice_payments ADD COLUMN IF NOT EXISTS linked INTEGER DEFAULT 0")
            db.execute("""
                UPDATE invoice_payments ip SET transaction_id = m.tid FROM (
                    SELECT DISTINCT ON (ip2.id) ip2.id AS pid, t.id AS tid
                    FROM invoice_payments ip2
                    JOIN sales s ON s.id = ip2.sale_id
                    JOIN transactions t ON t.ref_doc = s.num AND t.type = 'income'
                                       AND t.doc_date = ip2.payment_date
                                       AND ABS(t.amount - ip2.amount) < 0.005
                    WHERE ip2.transaction_id IS NULL
                      AND NOT EXISTS (SELECT 1 FROM invoice_payments x WHERE x.transaction_id = t.id)
                    ORDER BY ip2.id, t.id) m
                WHERE ip.id = m.pid""")
            db.commit()
        except Exception:
            db.rollback()
        # VAT on Finance entries: vat_rate NULL = default (20% for income, by category for
        # expenses); vat_exclude=1 = not a sale / outside VAT (loan, transfer, refund…)
        try:
            db.execute("ALTER TABLE transactions ADD COLUMN IF NOT EXISTS vat_rate REAL")
            db.execute("ALTER TABLE transactions ADD COLUMN IF NOT EXISTS vat_exclude INTEGER DEFAULT 0")
            db.commit()
        except Exception:
            db.rollback()
        # Import VAT per VAT period: C79 (paid at the border) and postponed (PVA statement)
        try:
            db.execute("""CREATE TABLE IF NOT EXISTS vat_import (
                date_from TEXT NOT NULL,
                date_to   TEXT NOT NULL,
                c79       REAL DEFAULT 0,
                pva       REAL DEFAULT 0,
                PRIMARY KEY (date_from, date_to)
            )""")
            db.commit()
        except Exception:
            db.rollback()
        # Recurring monthly expenses (rent, subscriptions…) posted into Finance automatically
        try:
            db.execute("""CREATE TABLE IF NOT EXISTS recurring_expenses (
                id           SERIAL PRIMARY KEY,
                "desc"       TEXT NOT NULL,
                amount       REAL NOT NULL DEFAULT 0,
                category     TEXT DEFAULT '',
                method       TEXT DEFAULT 'bank',
                contact_id   INTEGER REFERENCES contacts(id),
                contact      TEXT DEFAULT '',
                day_of_month INTEGER DEFAULT 1,
                start_date   TEXT NOT NULL,
                end_date     TEXT DEFAULT '',
                active       INTEGER DEFAULT 1,
                last_posted  TEXT DEFAULT ''
            )""")
            db.execute("ALTER TABLE transactions ADD COLUMN IF NOT EXISTS recurring_id INTEGER")
            db.commit()
        except Exception:
            db.rollback()
        # Payment terms: per-customer days (NULL = company default) and a due date per invoice
        try:
            db.execute("ALTER TABLE contacts ADD COLUMN IF NOT EXISTS payment_terms INTEGER")
            db.execute("ALTER TABLE sales ADD COLUMN IF NOT EXISTS due_date TEXT DEFAULT ''")
            db.execute("INSERT INTO settings(key,value) VALUES('default_terms_days','7') ON CONFLICT(key) DO NOTHING")
            # existing invoices: 7 days after the invoice date (what reminders already assumed)
            db.execute("""UPDATE sales SET due_date = to_char(doc_date::date + 7, 'YYYY-MM-DD')
                          WHERE COALESCE(due_date,'')='' AND doc_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'""")
            db.commit()
        except Exception:
            db.rollback()
        # Manufacturer / supplier article number, separate from our own SKU
        try:
            db.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS article TEXT DEFAULT ''")
            db.commit()
        except Exception:
            db.rollback()
        # Expense categories ("where the money goes")
        try:
            db.execute("ALTER TABLE transactions ADD COLUMN IF NOT EXISTS category TEXT DEFAULT ''")
            db.execute("""UPDATE transactions SET category='Stock purchases'
                          WHERE type='expense' AND COALESCE(category,'')=''
                            AND ref_doc IN (SELECT num FROM purchases)""")
            db.execute("""UPDATE transactions SET category='Unrecorded costs (adjustment)'
                          WHERE type='expense' AND COALESCE(category,'')=''
                            AND "desc" LIKE 'Bank reconciliation adjustment%%'""")
            db.commit()
        except Exception:
            db.rollback()
        try:
            db.execute("INSERT INTO settings(key,value) VALUES('reminder_enabled','1') ON CONFLICT(key) DO NOTHING")
            db.execute("INSERT INTO settings(key,value) VALUES('reminder_last_run','') ON CONFLICT(key) DO NOTHING")
            db.commit()
        except Exception:
            db.rollback()
        # Create default admin if no users exist
        if db.execute("SELECT COUNT(*) AS n FROM users").fetchone()['n'] == 0:
            db.execute("INSERT INTO users(username,password,role) VALUES(%s,%s,%s)",
                       ('admin', generate_password_hash('admin123', method='pbkdf2:sha256'), 'admin'))
            db.commit()
        if db.execute("SELECT COUNT(*) AS n FROM warehouses").fetchone()['n'] == 0:
            db.execute("INSERT INTO warehouses(name,location) VALUES('Main Warehouse','Kyiv, Boryspilska 14')")
            db.execute("INSERT INTO warehouses(name,location) VALUES('South Depot','Odesa, Morska 3')")
            db.execute("INSERT INTO products(sku,barcode,name,category,unit,cost,price,min_stock) VALUES('P001','4820000000011','Steel Pipe 50mm','Pipes','pcs',85,120,5)")
            db.execute("INSERT INTO products(sku,barcode,name,category,unit,cost,price,min_stock) VALUES('P002','4820000000022','Copper Wire 2.5mm','Electrical','m',11,18,20)")
            db.execute("INSERT INTO products(sku,barcode,name,category,unit,cost,price,min_stock) VALUES('P003','4820000000033','Cement 25kg','Building','bag',22,35,10)")
            db.execute("INSERT INTO products(sku,barcode,name,category,unit,cost,price,min_stock) VALUES('P004','4820000000044','PVC Sheet 4x8','Plastics','sheet',140,210,3)")
            for pid, wid, qty in [(1,1,45),(1,2,12),(2,1,320),(3,1,5),(3,2,80),(4,2,28)]:
                db.execute("INSERT INTO stock VALUES(%s,%s,%s) ON CONFLICT (product_id, warehouse_id) DO UPDATE SET qty=EXCLUDED.qty", (pid, wid, qty))
            db.execute("INSERT INTO contacts(name,type,phone,email,address,balance,discount_pct) VALUES('Alfa Supplies LLC','supplier','+380 44 123 4567','orders@alfa.ua','Kyiv, Promyslova 5',-4200,0)")
            db.execute("INSERT INTO contacts(name,type,phone,email,address,balance,discount_pct) VALUES('Build Masters Co','customer','+380 67 987 6543','buy@build.ua','Kyiv, Budivelnykiv 12',1800,5)")
            db.execute("INSERT INTO contacts(name,type,phone,email,address,balance,discount_pct) VALUES('TechElec Group','customer','+380 50 555 0099','info@techelec.ua','Odesa, Elektrychna 3',0,0)")
            db.execute('INSERT INTO transactions(doc_date,type,method,"desc",amount,contact) VALUES(\'2026-03-12\',\'income\',\'cash\',\'Payment SAL-001\',1500,\'Build Masters Co\')')
            db.execute('INSERT INTO transactions(doc_date,type,method,"desc",amount,contact) VALUES(\'2026-03-10\',\'expense\',\'bank\',\'Payment PUR-001\',1700,\'Alfa Supplies LLC\')')
            db.execute("INSERT INTO exchange_rates(currency,rate,set_date) VALUES('USD',41.5,'2026-03-01')")
            db.execute("INSERT INTO exchange_rates(currency,rate,set_date) VALUES('EUR',44.8,'2026-03-01')")
            db.execute("INSERT INTO discounts(name,type,value,applies_to) VALUES('Summer Sale','percent',10,'all')")
            db.execute("INSERT INTO discounts(name,type,value,applies_to) VALUES('VIP Customer','percent',15,'all')")
            db.commit()


def next_num(prefix, table):
    with get_db() as db:
        for _ in range(50):
            n = random.randint(1000, 9999)
            num = f"{prefix}-{n}"
            if not db.execute(f"SELECT 1 FROM {table} WHERE num=%s", (num,)).fetchone():
                return num
    return f"{prefix}-{random.randint(10000, 99999)}"


def get_settings():
    with get_db() as db:
        rows = db.execute("SELECT key, value FROM settings").fetchall()
    return {r['key']: r['value'] for r in rows}


@app.route('/login', methods=['GET', 'POST'])
def login():
    if session.get('user_id'):
        return redirect(url_for('dashboard'))
    error = None
    if request.method == 'POST':
        username = request.form.get('username', '').strip()
        password = request.form.get('password', '')
        with get_db() as db:
            user = db.execute("SELECT * FROM users WHERE username=%s", (username,)).fetchone()
        if user and check_password_hash(user['password'], password):
            session.permanent = True
            session['user_id'] = user['id']
            session['username'] = user['username']
            session['display_name'] = (user.get('display_name') or '').strip()
            session['role'] = user['role']
            next_page = request.args.get('next') or url_for('dashboard')
            return redirect(next_page)
        error = 'Invalid username or password'
    return render_template('login.html', error=error)


@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('login'))


# ── My Account ────────────────────────────────────────────────────────────────

@app.route('/account', methods=['GET', 'POST'])
def my_account():
    if request.method == 'POST':
        current_pw = request.form.get('current_password', '')
        new_pw = request.form.get('new_password', '')
        confirm_pw = request.form.get('confirm_password', '')
        if not new_pw:
            flash('New password cannot be empty', 'error')
            return redirect(url_for('my_account'))
        if new_pw != confirm_pw:
            flash('New passwords do not match', 'error')
            return redirect(url_for('my_account'))
        with get_db() as db:
            user = db.execute("SELECT * FROM users WHERE id=%s", (session['user_id'],)).fetchone()
            if not check_password_hash(user['password'], current_pw):
                flash('Current password is incorrect', 'error')
                return redirect(url_for('my_account'))
            db.execute("UPDATE users SET password=%s WHERE id=%s",
                       (generate_password_hash(new_pw, method='pbkdf2:sha256'), session['user_id']))
            db.commit()
        flash('Password changed successfully', 'success')
        return redirect(url_for('my_account'))
    return render_template('my_account.html')


# ── User Management ───────────────────────────────────────────────────────────

@app.route('/users')
@superadmin_required
def users_list():
    return redirect(url_for('admin_panel') + '#team')


@app.route('/users/add', methods=['POST'])
@superadmin_required
def add_user():
    username = request.form.get('username', '').strip()
    password = request.form.get('password', '')
    role = request.form.get('role', 'viewer')
    if not username or not password:
        flash('Username and password are required', 'error')
        return redirect(url_for('users_list'))
    if role not in ('admin', 'editor', 'viewer'):
        role = 'viewer'
    with get_db() as db:
        try:
            db.execute("INSERT INTO users(username,password,role) VALUES(%s,%s,%s)",
                       (username, generate_password_hash(password, method='pbkdf2:sha256'), role))
            db.commit()
            flash(f'User "{username}" created', 'success')
        except Exception:
            flash('Username already exists', 'error')
    return redirect(url_for('users_list'))


@app.route('/users/<int:uid>/delete', methods=['POST'])
@superadmin_required
def delete_user(uid):
    if uid == session.get('user_id'):
        flash('Cannot delete your own account', 'error')
        return redirect(url_for('users_list'))
    with get_db() as db:
        admin_count = db.execute("SELECT COUNT(*) AS n FROM users WHERE role='admin'").fetchone()['n']
        user = db.execute("SELECT * FROM users WHERE id=%s", (uid,)).fetchone()
        if user and user['role'] == 'admin' and admin_count <= 1:
            flash('Cannot delete the last admin account', 'error')
            return redirect(url_for('users_list'))
        db.execute("DELETE FROM users WHERE id=%s", (uid,))
        db.commit()
    flash('User deleted', 'success')
    return redirect(url_for('users_list'))


@app.route('/users/<int:uid>/reset-password', methods=['POST'])
@superadmin_required
def reset_user_password(uid):
    password = request.form.get('password', '')
    if not password:
        flash('Password cannot be empty', 'error')
        return redirect(url_for('users_list'))
    with get_db() as db:
        db.execute("UPDATE users SET password=%s WHERE id=%s",
                   (generate_password_hash(password, method='pbkdf2:sha256'), uid))
        db.commit()
    flash('Password updated', 'success')
    return redirect(url_for('users_list'))


@app.route('/users/<int:uid>/name', methods=['POST'])
@superadmin_required
def set_user_display_name(uid):
    name = request.form.get('display_name', '').strip()[:60]
    with get_db() as db:
        db.execute("UPDATE users SET display_name=%s WHERE id=%s", (name, uid))
        db.commit()
    if uid == session.get('user_id'):
        session['display_name'] = name
    flash('Name saved' if name else 'Name cleared', 'success')
    return redirect(url_for('users_list'))


@app.route('/users/<int:uid>/role', methods=['POST'])
@superadmin_required
def change_user_role(uid):
    role = request.form.get('role', 'viewer')
    if role not in ('admin', 'editor', 'viewer'):
        role = 'viewer'
    if uid == session.get('user_id') and role != 'admin':
        flash('Cannot remove admin role from your own account', 'error')
        return redirect(url_for('users_list'))
    with get_db() as db:
        if role != 'admin':
            admin_count = db.execute("SELECT COUNT(*) AS n FROM users WHERE role='admin'").fetchone()['n']
            user = db.execute("SELECT role FROM users WHERE id=%s", (uid,)).fetchone()
            if user and user['role'] == 'admin' and admin_count <= 1:
                flash('Cannot remove the last admin', 'error')
                return redirect(url_for('users_list'))
        db.execute("UPDATE users SET role=%s WHERE id=%s", (role, uid))
        db.commit()
    flash('Role updated', 'success')
    return redirect(url_for('users_list'))


# ── Admin hub & activity log ─────────────────────────────────────────────────

try:
    from zoneinfo import ZoneInfo
    _UK_TZ = ZoneInfo('Europe/London')
except Exception:          # tz database missing: show UTC
    _UK_TZ = None

# First path segment -> (singular noun, lookup kind for the record's name)
_AUDIT_ENTITIES = {
    'sales': ('invoice', 'sale'), 'purchases': ('purchase', 'purchase'),
    'products': ('product', 'product'), 'customers': ('contact', 'contact'),
    'categories': ('category', None), 'credit-notes': ('credit note', None),
    'debit-notes': ('debit note', None), 'quotes': ('quote', None),
    'finance': ('transaction', None), 'warehouses': ('warehouse', None),
    'users': ('user', None), 'transfers': ('transfer', None),
    'writeoffs': ('write-off', None), 'inventory': ('stock count', None),
    'supplier-orders': ('supplier order', None), 'exchange-rates': ('exchange rate', None),
    'discounts': ('discount', None), 'ttns': ('delivery note', None), 'pos': ('POS sale', None),
}
# Action keyword in the path -> (verb, kind). kind drives the icon/colour.
_AUDIT_ACTIONS = [
    ('reset-password', 'reset the password for', 'security'),
    ('role', 'changed the role of', 'security'),
    ('toggle_paid', 'changed paid status of', 'money'),
    ('toggle_received', 'changed received status of', 'edit'),
    ('payment', 'recorded a payment on', 'money'),
    ('email', 'emailed', 'email'),
    ('cancel', 'cancelled', 'delete'),
    ('archive', 'archived', 'edit'),
    ('delete', 'deleted', 'delete'),
    ('duplicate', 'duplicated', 'create'),
    ('import', 'imported', 'create'),
    ('bulk', 'bulk-edited', 'edit'),
    ('rename', 'renamed', 'edit'),
    ('manage', 'rearranged the catalogue', 'edit'),
    ('checkout', 'completed a', 'money'),
    ('from-invoice', 'created a purchase from an invoice', 'create'),
    ('add', 'added', 'create'),
    ('edit', 'edited', 'edit'),
]


def _uk_time(ts):
    """'YYYY-mm-dd HH:MM:SS' UTC text -> aware UK datetime (or naive UTC)."""
    try:
        dt = datetime.strptime(ts, '%Y-%m-%d %H:%M:%S')
    except (TypeError, ValueError):
        return None
    if _UK_TZ:
        from datetime import timezone
        dt = dt.replace(tzinfo=timezone.utc).astimezone(_UK_TZ)
    return dt


def _ago(dt, now):
    if not dt:
        return ''
    secs = (now - dt).total_seconds()
    if secs < 60:
        return 'just now'
    if secs < 3600:
        return f'{int(secs // 60)} min ago'
    if dt.date() == now.date():
        return dt.strftime('%H:%M')
    if (now.date() - dt.date()).days == 1:
        return 'yesterday ' + dt.strftime('%H:%M')
    if (now.date() - dt.date()).days < 7:
        return dt.strftime('%a %H:%M')
    return dt.strftime('%d/%m/%y')


def _describe_audit(db, rows):
    """Turn raw audit rows (method + path) into readable sentences with links."""
    parsed, want = [], {'sale': set(), 'purchase': set(), 'product': set(), 'contact': set()}
    for r in rows:
        parts = [x for x in (r['path'] or '').strip('/').split('/') if x]
        ids = [int(x) for x in parts if x.isdigit()]
        ent = _AUDIT_ENTITIES.get(parts[0]) if parts else None
        rid = ids[0] if ids else None
        if ent and ent[1] and rid:
            want[ent[1]].add(rid)
        parsed.append((r, parts, ent, rid))
    names = {k: {} for k in want}
    queries, kinds = [], []
    for kind, sql in (('sale', "SELECT id, num AS n FROM sales WHERE id = ANY(%s)"),
                      ('purchase', "SELECT id, num AS n FROM purchases WHERE id = ANY(%s)"),
                      ('product', "SELECT id, name AS n FROM products WHERE id = ANY(%s)"),
                      ('contact', "SELECT id, COALESCE(NULLIF(company,''), name) AS n FROM contacts WHERE id = ANY(%s)")):
        if want[kind]:
            queries.append((sql, [list(want[kind])])); kinds.append(kind)
    if queries:
        for kind, found in zip(kinds, db.batch(*queries)):
            names[kind] = {x['id']: x['n'] for x in found}
    links = {'sale': '/sales/{}', 'purchase': '/purchases/{}', 'product': '/products/edit/{}',
             'contact': '/customers/{}'}
    now = datetime.now(_UK_TZ) if _UK_TZ else datetime.utcnow()
    out = []
    for r, parts, ent, rid in parsed:
        dt = _uk_time(r['ts'])
        link = None
        if parts[:1] == ['login']:
            text, kind = 'signed in', 'signin'
        elif parts[:1] == ['settings']:
            text, kind = ('sent a test email' if 'test' in parts else 'updated company settings'), ('email' if 'test' in parts else 'settings')
        elif parts[:2] == ['admin', 'send-reminders']:
            text, kind = 'sent payment reminders', 'email'
        else:
            noun = ent[0] if ent else (parts[0].replace('-', ' ') if parts else 'page')
            verb, kind = 'changed', 'edit'
            if 'payment' in parts and 'delete' in parts:
                verb, kind = 'deleted a payment on', 'delete'
            for key, v, k in ([] if kind == 'delete' else _AUDIT_ACTIONS):
                if any(key == seg or seg.startswith(key) for seg in parts[1:]) or (key == 'add' and parts[1:2] == ['add']):
                    verb, kind = v, k
                    break
            if ent and ent[1] == 'contact' and parts[1:2] == ['add']:
                noun = 'contact'
            label = ''
            if rid and ent and ent[1]:
                label = names[ent[1]].get(rid) or ''
                if label and kind != 'delete':
                    link = links[ent[1]].format(rid)
            if verb.endswith('catalogue') or verb.startswith('created a purchase'):
                text = verb
            elif verb == 'completed a':
                text = f'completed a {noun}'
            elif label:
                text = f'{verb} {noun} {label}' if ent[1] in ('sale', 'purchase') else f'{verb} {noun} “{label}”'
            elif rid:
                text = f'{verb} {noun} #{rid}'
            elif verb in ('added', 'imported', 'bulk-edited'):
                text = f'{verb} {"a " if verb == "added" else ""}{noun}{"s" if verb != "added" else ""}'
                if noun[0] in 'aeiou' and verb == 'added':
                    text = f'added an {noun}'
            else:
                text = f'{verb} {noun}'
        out.append({'id': r['id'], 'user': r['username'] or '—', 'text': text, 'kind': kind,
                    'link': link, 'failed': (r['status'] or 0) >= 400,
                    'when': _ago(dt, now), 'stamp': dt.strftime('%d/%m/%y %H:%M') if dt else r['ts'],
                    'path': r['path'], 'method': r['method']})
    return out


_AUDIT_KIND_SQL = {   # no literal % here: batch() escapes % in param-less queries
    'signin': "path = '/login'",
    'delete': "(position('/delete' in path) > 0 OR position('/cancel' in path) > 0)",
    'money':  "(position('/payment' in path) > 0 OR position('toggle_paid' in path) > 0)",
    'change': "path <> '/login'",
}


@app.route('/admin')
@superadmin_required
def admin_panel():
    import shutil
    t0 = time.perf_counter()
    with get_db() as db:
        db.execute("SELECT 1").fetchone()
        db_ms = (time.perf_counter() - t0) * 1000
        (users, user_stats, recent, daily, settings_rows, db_size, reminders) = db.batch(
            "SELECT id, username, role, display_name FROM users ORDER BY role, username",
            """SELECT username, MAX(ts) AS last_ts,
                      COUNT(*) FILTER (WHERE ts >= to_char(now() AT TIME ZONE 'UTC' - interval '30 days', 'YYYY-MM-DD')) AS n30,
                      MAX(ts) FILTER (WHERE path = '/login') AS last_login
               FROM audit_log WHERE method NOT IN ('HEAD','OPTIONS') GROUP BY username""",
            "SELECT * FROM audit_log WHERE method NOT IN ('HEAD','OPTIONS') ORDER BY id DESC LIMIT 10",
            """SELECT substr(ts, 1, 10) AS day, COUNT(*) AS n FROM audit_log
               WHERE method NOT IN ('HEAD','OPTIONS') AND path <> '/login'
                 AND ts >= to_char(now() AT TIME ZONE 'UTC' - interval '13 days', 'YYYY-MM-DD')
               GROUP BY 1""",
            "SELECT key, value FROM settings",
            "SELECT pg_database_size(current_database()) AS b",
            """SELECT COUNT(*) FILTER (WHERE sent_at >= to_char(now() - interval '30 days', 'YYYY-MM-DD')) AS n30,
                      MAX(sent_at) AS last_sent FROM payment_reminders""")
        activity = _describe_audit(db, recent)
    st = {r['key']: r['value'] for r in settings_rows}
    now = datetime.now(_UK_TZ) if _UK_TZ else datetime.utcnow()
    stats = {r['username']: r for r in user_stats}
    team = []
    for u in users:
        s_ = stats.get(u['username'], {})
        last = _uk_time(s_.get('last_ts'))
        team.append({'id': u['id'], 'username': u['username'], 'role': u['role'],
                     'display_name': (u.get('display_name') or '').strip(),
                     'last_active': _ago(last, now) or 'never',
                     'online': bool(last and (now - last).total_seconds() < 900),
                     'n30': s_.get('n30') or 0})
    role_counts = {r: sum(1 for u in users if u['role'] == r) for r in ('admin', 'editor', 'viewer')}
    # 14-day activity sparkline (UTC days, oldest first)
    by_day = {r['day']: r['n'] for r in daily}
    today = datetime.utcnow().date()
    days = []
    for k in range(13, -1, -1):
        d = today - timedelta(days=k)
        days.append({'label': d.strftime('%a %d %b'), 'short': d.strftime('%a')[0], 'n': by_day.get(d.isoformat(), 0)})
    peak = max([d['n'] for d in days] + [1])
    # Photo storage on the NAS volume
    n_photos, photo_bytes = 0, 0
    try:
        with os.scandir(UPLOAD_FOLDER) as it:
            for e in it:
                if e.is_file():
                    n_photos += 1
                    photo_bytes += e.stat().st_size
        disk = shutil.disk_usage(UPLOAD_FOLDER)
        disk_free_gb = disk.free / 1e9
    except OSError:
        disk_free_gb = None
    host = (DATABASE_URL.split('@')[-1].split('/')[0]) if DATABASE_URL else ''
    region = next((name for code, name in (('eu-west-2', 'London'), ('us-east-1', 'N. Virginia, US'),
                   ('eu-central-1', 'Frankfurt'), ('us-east-2', 'Ohio, US')) if code in host), host or 'Not configured')
    email_via = 'Resend' if st.get('resend_api_key') else ('SMTP · ' + st['smtp_host'] if st.get('smtp_host') else None)
    company_fields = ['co_company', 'co_address', 'co_city', 'co_postcode', 'co_vat', 'co_email',
                      'co_phone', 'co_bank_name', 'co_sort_code', 'co_account_number', 'co_logo']
    company_missing = [f for f in company_fields if not (st.get(f) or '').strip()]
    rem = reminders[0] if reminders else {}
    health = {
        'db_region': region, 'db_ms': db_ms, 'db_mb': (db_size[0]['b'] / 1e6) if db_size else 0,
        'photos': n_photos, 'photo_mb': photo_bytes / 1e6, 'disk_free_gb': disk_free_gb,
        'email_via': email_via, 'reminders_on': bool(st.get('reminder_enabled')),
        'reminders_server_off': not globals().get('REMINDER_WORKER_ENABLED', True),
        'reminder_last_run': st.get('reminder_last_run', ''), 'reminders_30': rem.get('n30') or 0,
        'company_done': len(company_fields) - len(company_missing), 'company_total': len(company_fields),
    }
    return render_template('admin.html', team=team, role_counts=role_counts, activity=activity,
                           days=days, peak=peak, health=health, co_name=st.get('co_company') or 'NEON')


@app.route('/audit-log')
@admin_required
def audit_log():
    page = max(int(request.args.get('page', 1) or 1), 1)
    per_page = 50
    user_filter = request.args.get('user', '')
    kind = request.args.get('kind', '')
    day = request.args.get('day', '')
    with get_db() as db:
        where = "WHERE method NOT IN ('HEAD','OPTIONS')"
        params = []
        if user_filter:
            where += " AND username=%s"; params.append(user_filter)
        if kind in _AUDIT_KIND_SQL:
            where += " AND " + _AUDIT_KIND_SQL[kind]
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}', day):
            where += " AND substr(ts, 1, 10) = %s"; params.append(day)
        total_rows, rows, users = db.batch(
            (f"SELECT COUNT(*) AS n FROM audit_log {where}", params),
            (f"SELECT * FROM audit_log {where} ORDER BY id DESC LIMIT %s OFFSET %s",
             params + [per_page, (page - 1) * per_page]),
            "SELECT DISTINCT username FROM audit_log WHERE username IS NOT NULL ORDER BY username")
        entries = _describe_audit(db, rows)
    total = total_rows[0]['n']
    pages = max((total + per_page - 1) // per_page, 1)
    # Group entries by UK calendar day for the timeline
    groups = []
    for e in entries:
        d = e['stamp'][:8]
        if not groups or groups[-1]['day'] != d:
            groups.append({'day': d, 'items': []})
        groups[-1]['items'].append(e)
    return render_template('audit_log.html', groups=groups, page=page, pages=pages, total=total,
                           user_filter=user_filter, kind=kind, day=day, users=users)


@app.route('/api/address-lookup')
@admin_required
def address_lookup():
    import urllib.request
    import urllib.error
    import urllib.parse
    postcode = re.sub(r'\s+', '', request.args.get('postcode', '')).upper()
    if not re.fullmatch(r'(?:GIR0AA|[A-Z]{1,2}[0-9][A-Z0-9]?[0-9][A-Z]{2})', postcode):
        return jsonify(error='Enter a complete UK postcode, for example SW1A 2AA.'), 400
    key = (os.environ.get('IDEAL_POSTCODES_API_KEY') or get_settings().get('address_lookup_api_key') or '').strip()
    if not key:
        return jsonify(error='Address finder needs setup: ask an administrator to add an Ideal Postcodes API key in Settings. You can enter the address manually.'), 503
    req = urllib.request.Request('https://api.ideal-postcodes.co.uk/v1/postcodes/' + urllib.parse.quote(postcode),
        headers={'Authorization': 'Bearer ' + key, 'Accept': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=12) as response:
            payload = json.load(response)
        if payload.get('code') != 2000:
            return jsonify(error='Address lookup was unavailable. Check the provider account or enter the address manually.'), 502
        addresses = []
        for row in payload.get('result', []):
            addresses.append(dict(
                label=', '.join(str(row.get(k) or '') for k in ('line_1','line_2','line_3','post_town','postcode') if row.get(k)),
                address=row.get('line_1') or '',
                address2=', '.join(row[k] for k in ('line_2','line_3') if row.get(k)),
                city=row.get('post_town') or '', postcode=row.get('postcode') or '',
                country='United Kingdom'))
        return jsonify(addresses=addresses)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return jsonify(addresses=[])
        message = 'Address lookup is unavailable. Please try again or enter the address manually.'
        if exc.code in (401,402,403):
            message = 'Address finder account needs attention. Ask an administrator to check its API key and lookup credit.'
        return jsonify(error=message), 502
    except (OSError, ValueError):
        return jsonify(error='Address lookup could not connect. Please try again or enter the address manually.'), 502


@app.route('/settings', methods=['GET', 'POST'])
@superadmin_required
def settings_page():
    if request.method == 'POST':
        fields = ['co_name', 'co_company', 'co_address', 'co_address2', 'co_city', 'co_postcode',
                  'co_country', 'co_vat', 'co_email', 'co_phone', 'co_registration',
                  'co_tagline', 'co_subtitle',
                  'co_delivery_address', 'co_delivery_address2', 'co_delivery_city', 'co_delivery_postcode', 'co_delivery_country',
                  'co_bank_name', 'co_sort_code', 'co_account_number',
                  'smtp_host', 'smtp_port', 'smtp_user', 'smtp_pass', 'smtp_from', 'smtp_tls',
                  'resend_api_key', 'address_lookup_api_key', 'default_terms_days', 'vat_quarter_end']
        # Boolean toggles (checkboxes)
        with get_db() as db:
            db.execute("INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
                       ('co_hide_stock', '1' if request.form.get('co_hide_stock') else ''))
            db.execute("INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
                       ('reminder_enabled', '1' if request.form.get('reminder_enabled') else ''))
            # Catalogue prices: '1'/'0' explicitly (unset '' is treated as show)
            db.execute("INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
                       ('co_catalog_prices', '1' if request.form.get('co_catalog_prices') else '0'))
        with get_db() as db:
            for f in fields:
                db.execute("INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
                           (f, request.form.get(f, '')))
            logo_file = request.files.get('co_logo')
            if logo_file and logo_file.filename and allowed_file(logo_file.filename):
                ext = logo_file.filename.rsplit('.', 1)[1].lower()
                logo_path = os.path.join(UPLOAD_FOLDER, '..', f'logo.{ext}')
                logo_path = os.path.normpath(logo_path)
                logo_file.save(logo_path)
                db.execute("INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
                           ('co_logo', f'logo.{ext}'))
            db.commit()
        flash('Settings saved', 'success')
        return redirect(url_for('settings_page'))
    s = get_settings()
    return render_template('settings.html', s=s)


# ── Dashboard ────────────────────────────────────────────────────────────────

@app.route('/')
def dashboard():
    with get_db() as db:
        if 'display_name' not in session and session.get('user_id'):
            row = db.execute("SELECT display_name FROM users WHERE id=%s", (session['user_id'],)).fetchone()
            session['display_name'] = ((row or {}).get('display_name') or '').strip()
        _post_recurring_soon(db)
        (products, warehouses, sales, cash, monthly, top_products,
         status_counts, outstanding_rows) = db.batch(
            """SELECT p.id, p.name, p.unit, p.cost, p.min_stock, COALESCE(st.qty, 0) AS stock_qty
               FROM products p
               LEFT JOIN (SELECT product_id, SUM(qty) AS qty FROM stock GROUP BY product_id) st
                      ON st.product_id = p.id""",
            "SELECT id FROM warehouses",
            "SELECT * FROM sales ORDER BY doc_date DESC LIMIT 8",
            """SELECT COALESCE(SUM(amount::float8) FILTER (WHERE type='income'), 0)  AS income,
                      COALESCE(SUM(amount::float8) FILTER (WHERE type='expense'), 0) AS expenses
               FROM transactions""",
            """SELECT to_char(doc_date::date, 'YYYY-MM') as month,
                      SUM(total) as total, COUNT(*) as count
               FROM sales WHERE status='completed'
               GROUP BY month ORDER BY month DESC LIMIT 12""",
            """SELECT p.name, SUM(si.qty * si.price) as revenue, SUM(si.qty) as units
               FROM sale_items si
               JOIN products p ON p.id = si.product_id
               JOIN sales s ON s.id = si.sale_id
               WHERE s.status = 'completed'
               GROUP BY si.product_id, p.name ORDER BY revenue DESC LIMIT 6""",
            """SELECT status, COUNT(*) as cnt, COALESCE(SUM(total),0) as total
               FROM sales GROUP BY status""",
            """SELECT COALESCE(SUM(GREATEST(s.total - COALESCE(ip.paid_sum,0), 0)),0) AS amt,
                      COUNT(*) AS cnt
               FROM sales s
               LEFT JOIN (SELECT sale_id, SUM(amount) AS paid_sum FROM invoice_payments GROUP BY sale_id) ip
                      ON ip.sale_id = s.id
               WHERE s.paid=0 AND s.archived=0 AND s.status='completed'""")
        stock_totals = {p['id']: p['stock_qty'] for p in products}
        stock_value = sum(stock_totals.get(p['id'], 0) * p['cost'] for p in products)
        low_stock = []
        for p in products:
            qty = stock_totals.get(p['id'], 0)
            if qty <= p['min_stock']:
                low_stock.append({'name': p['name'], 'qty': qty, 'min_stock': p['min_stock'], 'unit': p['unit']})
        income, expenses = cash[0]['income'], cash[0]['expenses']
        completed_revenue = next((r['total'] for r in status_counts if r['status'] == 'completed'), 0)
        pending_sales = next((r['cnt'] for r in status_counts if r['status'] == 'pending'), 0)
        outstanding_row = outstanding_rows[0]
        outstanding = outstanding_row['amt']
        unpaid_count = outstanding_row['cnt']
    return render_template('dashboard.html',
        product_count=len(products), warehouse_count=len(warehouses),
        stock_value=stock_value, completed_revenue=completed_revenue,
        pending_sales=pending_sales, net_cash=income - expenses,
        outstanding=outstanding, unpaid_count=unpaid_count,
        recent_sales=sales, low_stock=low_stock,
        monthly_sales=list(reversed([dict(m) for m in monthly])),
        top_products=[dict(r) for r in top_products],
        status_counts=[dict(r) for r in status_counts])


# ── Products ─────────────────────────────────────────────────────────────────

@app.route('/products')
def products():
    q = request.args.get('q', '')
    cat = request.args.get('cat', '')
    subcat = request.args.get('subcat', '')
    subsubcat = request.args.get('subsubcat', '')
    with get_db() as db:
        base = "SELECT * FROM products WHERE 1=1"
        params = []
        if q:
            base += " AND (name ILIKE %s OR sku ILIKE %s OR barcode ILIKE %s OR article ILIKE %s)"
            params += [f'%{q}%', f'%{q}%', f'%{q}%', f'%{q}%']
        if cat:
            base += " AND category=%s"
            params.append(cat)
        if subcat:
            base += " AND subcategory=%s"
            params.append(subcat)
        if subsubcat:
            base += " AND subsubcategory=%s"
            params.append(subsubcat)
        # Full category tree (all depths) feeds the cascading Category → Sub → Sub-sub pickers
        rows, warehouses, categories, subcategories, cat_tree, stock_rows = db.batch(
            (base + " ORDER BY name", params),
            "SELECT * FROM warehouses",
            "SELECT DISTINCT category FROM products WHERE category!='' ORDER BY category",
            "SELECT DISTINCT category, subcategory FROM products WHERE subcategory!='' ORDER BY subcategory",
            "SELECT id, name, parent_id FROM categories ORDER BY name",
            "SELECT product_id, warehouse_id, qty FROM stock")
        stock_lookup = {(r['product_id'], r['warehouse_id']): r['qty'] for r in stock_rows}
        result = []
        for p in rows:
            stock_by_wh, total = {}, 0
            for w in warehouses:
                q_val = stock_lookup.get((p['id'], w['id']), 0)
                stock_by_wh[w['id']] = q_val
                total += q_val
            result.append({'product': p, 'stock': stock_by_wh, 'total': total, 'low': total <= p['min_stock']})
    return render_template('products.html', products=result, warehouses=warehouses,
                           categories=categories, subcategories=subcategories, cat_tree=cat_tree,
                           q=q, cat=cat, subcat=subcat, subsubcat=subsubcat)


@app.route('/products/catalog')
def product_catalog():
    ids = request.args.get('ids', '')
    with get_db() as db:
        if ids:
            id_list = [int(i) for i in ids.split(',') if i.strip().isdigit()]
            placeholders = ','.join(['%s'] * len(id_list))
            prod_q = (f"SELECT * FROM products WHERE id IN ({placeholders})", id_list)
        else:
            prod_q = "SELECT * FROM products WHERE in_catalog=1"
        rows, stock_rows, cat_rows, sub_rows, prod_rows = db.batch(
            prod_q,
            "SELECT product_id, SUM(qty) AS total FROM stock GROUP BY product_id",
            "SELECT category, sort_order FROM catalog_category_order",
            "SELECT category, subcategory, sort_order FROM catalog_subcategory_order",
            "SELECT product_id, sort_order FROM catalog_product_order")
        stock_map = {r['product_id']: r['total'] for r in stock_rows}
        cat_order = {r['category']: r['sort_order'] for r in cat_rows}
        sub_order = {(r['category'], r['subcategory']): r['sort_order'] for r in sub_rows}
        prod_order = {r['product_id']: r['sort_order'] for r in prod_rows}
    # Build flat products list, sort by category/subcategory/product custom order
    products = [dict(p) for p in rows]
    for p in products:
        p['stock_total'] = stock_map.get(p['id'], 0) or 0
    products.sort(key=lambda p: (
        cat_order.get(p['category'] or 'Uncategorised', 9999),
        p['category'] or '',
        sub_order.get((p['category'] or 'Uncategorised', p['subcategory'] or ''), 9999),
        p['subcategory'] or '',
        prod_order.get(p['id'], 9999),
        p['name'] or '',
    ))
    all_cats = {(p['category'] or 'Uncategorised') for p in products}
    categories = sorted(all_cats, key=lambda c: (cat_order.get(c, 9999), c))
    return render_template('product_catalog.html',
                           products=products,
                           categories=categories,
                           co=get_settings(),
                           now=date.today())


# ── Headless PDF renderer (public, one-time token) ───────────────────────────
def _catalog_data():
    """Shared helper: return products, categories, co, now for catalog."""
    with get_db() as db:
        rows, stock_rows, cat_rows, sub_rows, prod_rows = db.batch(
            "SELECT * FROM products WHERE in_catalog=1",
            "SELECT product_id, SUM(qty) AS total FROM stock GROUP BY product_id",
            "SELECT category, sort_order FROM catalog_category_order",
            "SELECT category, subcategory, sort_order FROM catalog_subcategory_order",
            "SELECT product_id, sort_order FROM catalog_product_order")
        cat_order = {r['category']: r['sort_order'] for r in cat_rows}
        sub_order = {(r['category'], r['subcategory']): r['sort_order'] for r in sub_rows}
        prod_order = {r['product_id']: r['sort_order'] for r in prod_rows}
    stock_map = {r['product_id']: r['total'] for r in stock_rows}
    products = [dict(p) for p in rows]
    for p in products:
        p['stock_total'] = stock_map.get(p['id'], 0) or 0
    products.sort(key=lambda p: (
        cat_order.get(p['category'] or 'Uncategorised', 9999),
        p['category'] or '',
        sub_order.get((p['category'] or 'Uncategorised', p['subcategory'] or ''), 9999),
        p['subcategory'] or '',
        p['subsubcategory'] or '',
        prod_order.get(p['id'], 9999),
        p['name'] or '',
    ))
    all_cats = {(p['category'] or 'Uncategorised') for p in products}
    categories = sorted(all_cats, key=lambda c: (cat_order.get(c, 9999), c))
    return products, categories


@app.route('/products/catalog/render')
def catalog_render():
    """Token-gated, auth-free render used by Chrome headless for PDF export."""
    token = request.args.get('token', '')
    now = time.time()
    with get_db() as db:
        db.execute("DELETE FROM catalog_tokens WHERE expires_at < %s", (now,))
        row = db.execute("SELECT token FROM catalog_tokens WHERE token=%s AND expires_at >= %s", (token, now)).fetchone()
        if not row:
            return 'Forbidden', 403
        db.execute("DELETE FROM catalog_tokens WHERE token=%s", (token,))
    products, categories = _catalog_data()
    return render_template('product_catalog.html',
                           products=products,
                           categories=categories,
                           co=get_settings(),
                           now=date.today())


def _build_catalog_pdf(b2b):
    """Build the branded print catalogue. b2b=True leaves prices out. Returns (pdf_bytes, filename)."""
    from reportlab.lib.pagesizes import A4
    from reportlab.lib import colors
    from reportlab.platypus import (BaseDocTemplate, PageTemplate, Frame,
                                    Table, TableStyle, Paragraph, Spacer,
                                    Image, PageBreak)
    from reportlab.platypus.tableofcontents import TableOfContents
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.lib.enums import TA_RIGHT, TA_LEFT, TA_CENTER
    from PIL import Image as PILImage

    from xml.sax.saxutils import escape, unescape
    products, categories = _catalog_data()
    co = get_settings()
    show_prices = not b2b and (co.get('co_catalog_prices', '') != '0')

    GOLD  = colors.HexColor('#d9a024')
    DARK  = colors.HexColor('#20324a')
    SLATE = colors.HexColor('#64748b')
    MUTED = colors.HexColor('#94a3b8')
    LIGHT = colors.HexColor('#f8fafc')
    LINE  = colors.HexColor('#e2e8f0')

    def ps(name, **kw):
        return ParagraphStyle(name, **kw)

    s_cover_title = ps('cv_t',  fontSize=32, fontName='Helvetica-Bold', textColor=colors.white, leading=38, alignment=TA_CENTER)
    s_cover_sub   = ps('cv_s',  fontSize=11, fontName='Helvetica',      textColor=colors.HexColor('#ffffffdd'), leading=15, alignment=TA_CENTER)
    s_cover_addr  = ps('cv_a',  fontSize=10, fontName='Helvetica-Bold', textColor=colors.white, leading=14, alignment=TA_CENTER)
    s_cover_year  = ps('cv_y',  fontSize=14, fontName='Helvetica-Bold', textColor=colors.HexColor('#ffffff99'), leading=18, alignment=TA_CENTER)

    s_toc_banner  = ps('tc_b',  fontSize=18, fontName='Helvetica-Bold', textColor=colors.white, leading=22, letterSpacing=1.5)
    s_toc_head    = ps('tc_h',  fontSize=8,  fontName='Helvetica-Bold', textColor=MUTED, leading=10, letterSpacing=0.7)
    s_toc_num     = ps('tc_n',  fontSize=14, fontName='Helvetica-Bold', textColor=GOLD, leading=18)
    s_toc_name    = ps('tc_nm', fontSize=11, fontName='Helvetica-Bold', textColor=DARK, leading=14, letterSpacing=0.5)

    s_cat_banner  = ps('ct_b',  fontSize=24, fontName='Helvetica-Bold', textColor=DARK, leading=29, letterSpacing=1.2)
    s_sub_banner  = ps('sb_b',  fontSize=12, fontName='Helvetica-Bold', textColor=SLATE, leading=15, letterSpacing=0.8)
    s_sub_head    = ps('sb_h',  fontSize=10, fontName='Helvetica-Bold', textColor=DARK, leading=13, keepWithNext=True, letterSpacing=0.6)
    s_subsub_head = ps('ss_h',  fontSize=8,  fontName='Helvetica-Bold', textColor=SLATE, leading=11, letterSpacing=0.8, leftIndent=0, keepWithNext=True)
    s_prod_name   = ps('pd_n',  fontSize=10, fontName='Helvetica-Bold', textColor=DARK, leading=12, letterSpacing=0.4)
    s_tbl_head    = ps('tb_h',  fontSize=7,  fontName='Helvetica-Bold', textColor=MUTED, leading=9,  letterSpacing=1)
    s_tbl_code    = ps('tb_c',  fontSize=9,  fontName='Helvetica-Bold', textColor=DARK, leading=11)
    s_tbl_carton  = ps('tb_ct', fontSize=9,  fontName='Helvetica',      textColor=colors.HexColor('#475569'), leading=11, alignment=TA_RIGHT)
    # Grid-card styles (premium multi-column layout)
    s_card_name   = ps('cd_n',  fontSize=9.5, fontName='Helvetica-Bold', textColor=DARK,  leading=12, alignment=TA_LEFT)
    s_card_lbl    = ps('cd_l',  fontSize=6.5, fontName='Helvetica-Bold', textColor=MUTED, leading=7,   letterSpacing=0.8)
    s_card_lblR   = ps('cd_lr', fontSize=6.5, fontName='Helvetica-Bold', textColor=MUTED, leading=7,   letterSpacing=0.8, alignment=TA_RIGHT)
    s_card_code   = ps('cd_c',  fontSize=8,   fontName='Helvetica-Bold', textColor=DARK,  leading=10)
    s_card_carton = ps('cd_ct', fontSize=7.5, fontName='Helvetica',      textColor=SLATE, leading=10,  alignment=TA_RIGHT)
    s_card_price  = ps('cd_pr', fontSize=10.5,fontName='Helvetica-Bold', textColor=DARK,  leading=12,  leftIndent=8)

    buf = io.BytesIO()
    W, H = A4
    LM = RM = 15*mm
    TM = 23*mm
    BM = 17*mm
    UW = W - LM - RM
    UH = H - TM - BM

    logo_path = ''
    if co.get('co_logo'):
        lp = os.path.join(os.path.dirname(__file__), 'static', 'uploads', co['co_logo'])
        if os.path.exists(lp):
            logo_path = lp

    today_str = date.today().strftime('%d/%m/%y')
    co_name = co.get('co_company') or co.get('co_name') or 'PRODUCT CATALOGUE'
    addr_parts = [co.get('co_address',''), co.get('co_address2',''), co.get('co_city',''), co.get('co_postcode','')]
    address = ', '.join(x for x in addr_parts if x)

    # ── Frame templates ─────────────────────────────────────────────────────
    def _draw_page_num(canv, doc):
        canv.saveState()
        canv.setStrokeColor(LINE)
        canv.setLineWidth(0.5)
        canv.line(LM, H-16*mm, W-RM, H-16*mm)
        canv.setFillColor(DARK)
        canv.setFont('Helvetica-Bold', 8)
        canv.drawString(LM, H-12*mm, 'NEON / PRODUCT CATALOGUE')
        canv.setFont('Helvetica', 7)
        canv.setFillColor(SLATE)
        canv.drawRightString(W-RM, H-12*mm, str(date.today().year))
        canv.line(LM, 13*mm, W-RM, 13*mm)
        canv.drawRightString(W-RM, 8*mm, f'{canv.getPageNumber():02d}')
        canv.restoreState()

    def _draw_cover(canv, doc):
        canv.saveState()
        canv.setFillColor(GOLD)
        canv.rect(0, 0, W, H, fill=1, stroke=0)
        if logo_path:
            canv.drawImage(logo_path, 20*mm, H-49*mm, width=80*mm, height=25*mm,
                           preserveAspectRatio=True, anchor='sw', mask='auto')
        else:
            canv.setFillColor(DARK)
            canv.setFont('Helvetica-Bold', 44)
            canv.drawString(20*mm, H-42*mm, 'NEON')
        canv.setFillColor(DARK)
        canv.setFont('Helvetica', 10)
        canv.drawString(20*mm, H-91*mm, ('TRADE COLLECTION / ' if b2b else 'THE COLLECTION / ') + str(date.today().year))
        canv.setFont('Helvetica-Bold', 50)
        canv.drawString(20*mm, H-117*mm, 'Product')
        canv.drawString(20*mm, H-137*mm, 'Catalogue')
        canv.setFillColor(DARK)
        canv.roundRect(20*mm, H-162*mm, 28*mm, 2*mm, 1*mm, fill=1, stroke=0)
        canv.setLineWidth(1)
        canv.setStrokeColor(DARK)
        canv.line(20*mm, 61*mm, W-20*mm, 61*mm)
        contact_style = ps('cover_contact', fontName='Helvetica-Bold', fontSize=10,
                           leading=15, textColor=DARK)
        lines = []
        if address:
            lines.append(escape(address.upper()))
        contacts = [co.get('co_phone'), co.get('co_email')]
        lines.append(escape('  /  '.join(v for v in contacts if v)))
        if b2b:
            lines.append('For trade enquiries, contact us with the article codes and quantities.')
        para = Paragraph('<br/>'.join(lines), contact_style)
        _, height = para.wrap(W-40*mm, 48*mm)
        para.drawOn(canv, 20*mm, 53*mm-height)
        canv.restoreState()

    frame_normal = Frame(LM, BM, UW, UH, id='normal', leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)
    frame_full   = Frame(0, 0, W, H, id='full', leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)

    class CatalogueDoc(BaseDocTemplate):
        def afterFlowable(self, flowable):
            for entry in getattr(flowable, '_toc_entries', []):
                self.notify('TOCEntry', (0, entry, self.page))
                # PDF bookmark per category: shows in PDF readers' sidebar and
                # feeds the "Jump to section" menu of the online catalogue.
                key = 'sec%d' % id(flowable)
                self.canv.bookmarkPage(key)
                self.canv.addOutlineEntry(unescape(entry), key, level=0)

    doc = CatalogueDoc(buf, pagesize=A4)
    doc.addPageTemplates([
        PageTemplate(id='cover',  frames=[frame_full],   onPage=_draw_cover),
        PageTemplate(id='toc',    frames=[frame_normal], onPage=_draw_page_num),
        PageTemplate(id='normal', frames=[frame_normal], onPage=_draw_page_num),
    ])

    story = []

    # The cover is drawn on its own page; switch templates before each break.
    from reportlab.platypus import NextPageTemplate, HRFlowable
    story.extend([Spacer(1, 1), NextPageTemplate('toc'), PageBreak()])
    story.append(Paragraph('Contents', ps('contents_title', fontName='Helvetica-Bold',
                                        fontSize=30, leading=36, textColor=DARK)))
    story.append(Spacer(1, 5*mm))
    story.append(HRFlowable(width=24*mm, thickness=3, color=GOLD, hAlign='LEFT'))
    story.append(Spacer(1, 14*mm))
    toc = TableOfContents()
    toc.levelStyles = [ps('toc_level', fontName='Helvetica', fontSize=13,
                          leading=22, textColor=DARK, spaceBefore=12,
                          spaceAfter=10, leftIndent=0, firstLineIndent=0)]
    story.append(toc)
    story.extend([NextPageTemplate('normal'), PageBreak()])

    # ── Category pages ───────────────────────────────────────────────────────
    story.append(NextPageTemplate('normal'))

    from reportlab.platypus import KeepTogether
    NCOLS     = 3                                   # products per row
    GUT       = 5*mm                                # gutter between cards
    CARD_W    = (UW - (NCOLS - 1) * GUT) / NCOLS    # card width
    IMG_BOX_H = 58*mm                               # image panel height
    IMG_MAX_W = CARD_W - 8*mm
    IMG_MAX_H = IMG_BOX_H - 5*mm
    NAME_H    = 27*mm                               # fixed name row → aligned grid
    TINT = colors.HexColor('#fbf3dc')  # very light gold tint

    def _img_source(photo):
        """Return a file path or BytesIO of the image, or None.
        Handles both Cloudinary/remote URLs and local uploads."""
        if not photo:
            return None
        if photo.startswith('http'):
            # Remote (Cloudinary) — download into memory
            try:
                import urllib.request
                # Request a bounded image from Cloudinary before decoding it on Render.
                from urllib.parse import urlsplit
                if urlsplit(photo).hostname == 'res.cloudinary.com' and '/image/upload/' in photo:
                    photo = photo.replace('/image/upload/', '/image/upload/c_limit,w_900,h_900,q_auto,f_png/', 1)
                req = urllib.request.Request(photo, headers={'User-Agent': 'Mozilla/5.0'})
                with urllib.request.urlopen(req, timeout=15) as resp:
                    return io.BytesIO(resp.read())
            except Exception:
                return None
        # Local file
        local = os.path.join(os.path.dirname(__file__), 'static', 'uploads', 'products', photo)
        return local if os.path.exists(local) else None

    def _prepare_catalog_photo(photo):
        """Prepare compressed photo bytes off the PDF rendering thread."""
        src = _img_source(photo)
        if src is None:
            return None
        try:
            pil = _prepare_product_image(PILImage.open(src))
            pil.load()
            pw, ph = pil.size
            ratio = min(IMG_MAX_W / pw, IMG_MAX_H / ph)
            # Downscale to print size (~200dpi) and re-encode small, so the PDF
            # embeds a thumbnail instead of the full-res source — keeps memory
            # low enough to build the whole catalogue on the 512 MB tier.
            target_px = int(max(IMG_MAX_W, IMG_MAX_H) / mm / 25.4 * 200)
            pil.thumbnail((target_px, target_px), PILImage.LANCZOS)
            thumb, _ = _encode_product_image(pil)
            return (thumb.getvalue(), pw*ratio, ph*ratio)
        except Exception:
            return None

    # Fetch and resize a bounded number of images concurrently. Never share
    # ReportLab flowables between threads or retain full-resolution downloads.
    from concurrent.futures import ThreadPoolExecutor
    photo_keys = list(dict.fromkeys(p.get('photo') for p in products if p.get('photo')))
    with ThreadPoolExecutor(max_workers=4) as executor:
        photo_assets = dict(zip(photo_keys, executor.map(_prepare_catalog_photo, photo_keys)))

    def _img_flowable(photo):
        asset = photo_assets.get(photo)
        if asset is None:
            return None
        data, width, height = asset
        return Image(io.BytesIO(data), width=width, height=height, mask='auto')

    def _category_banner(cat_name):
        """Gold rounded banner at the top-left of a category page."""
        p = Paragraph(escape(cat_name), s_cat_banner)
        banner = Table([[p]], colWidths=[UW])
        banner.setStyle(TableStyle([
            ('LEFTPADDING', (0,0), (-1,-1), 0),
            ('RIGHTPADDING', (0,0), (-1,-1), 0),
            ('TOPPADDING', (0,0), (-1,-1), 3*mm),
            ('BOTTOMPADDING', (0,0), (-1,-1), 4*mm),
            ('LINEBELOW', (0,0), (-1,-1), 2, GOLD),
        ]))
        banner._toc_entry = escape(cat_name)
        banner.keepWithNext = True
        return banner

    def _subcategory_banner(sub_name):
        """Thin secondary banner marking a subcategory change within a category."""
        p = Paragraph(escape(sub_name), s_sub_banner)
        banner = Table([[p]], colWidths=[UW])
        banner.setStyle(TableStyle([
            ('LEFTPADDING', (0,0), (-1,-1), 0),
            ('RIGHTPADDING', (0,0), (-1,-1), 0),
            ('TOPPADDING', (0,0), (-1,-1), 1*mm),
            ('BOTTOMPADDING', (0,0), (-1,-1), 2*mm),
            ('LINEBELOW', (0,0), (-1,-1), 0.75, LINE),
        ]))
        return banner

    def _product_card(p, name_height=None):
        """Vertical product card: image panel on top, name, then CODE / CARTON
        spec row. Fixed row heights keep every card the same size for a clean grid."""
        code = (p.get('article') or '').strip() or (p.get('sku') or '').strip() or '—'
        if p.get('carton_qty'):
            carton = f'{int(p["carton_qty"])} {p.get("unit") or "pcs"}/ctn'
        else:
            carton = '—'
        name = (p.get('name') or '').strip()
        from xml.sax.saxutils import escape
        name = escape(name)

        # Image panel (or a subtle placeholder)
        img = _img_flowable(p.get('photo') or '')
        img_box = Table([[img if img is not None else '']],
                        colWidths=[CARD_W], rowHeights=[IMG_BOX_H])
        img_box.setStyle(TableStyle([
            ('BACKGROUND',   (0,0), (-1,-1), LIGHT),
            ('ALIGN',        (0,0), (-1,-1), 'CENTER'),
            ('VALIGN',       (0,0), (-1,-1), 'MIDDLE'),
            ('LEFTPADDING',  (0,0), (-1,-1), 4),
            ('RIGHTPADDING', (0,0), (-1,-1), 4),
            ('TOPPADDING',   (0,0), (-1,-1), 4),
            ('BOTTOMPADDING',(0,0), (-1,-1), 4),
            ('LINEBELOW',    (0,0), (-1,-1), 1.4, GOLD),
        ]))

        spec = Table(
            [[Paragraph('ARTICLE', s_card_lbl),  Paragraph('PCS / CARTON', s_card_lblR)],
             [Paragraph(escape(str(code)), s_card_code),   Paragraph(escape(carton), s_card_carton)]],
            colWidths=[CARD_W * 0.46, CARD_W * 0.54]
        )
        spec.setStyle(TableStyle([
            ('VALIGN',        (0,0), (-1,-1), 'BOTTOM'),
            ('LEFTPADDING',   (0,0), (-1,-1), 8),
            ('RIGHTPADDING',  (0,0), (-1,-1), 8),
            ('TOPPADDING',    (0,0), (-1,0),  5),
            ('BOTTOMPADDING', (0,0), (-1,0),  0),
            ('TOPPADDING',    (0,1), (-1,1),  1),
            ('BOTTOMPADDING', (0,1), (-1,1),  7),
        ]))

        from reportlab.platypus import KeepInFrame
        breadcrumb = ' / '.join(str(p.get(k) or '') for k in ('category', 'subcategory', 'subsubcategory') if p.get(k))
        details = KeepInFrame(CARD_W - 16, NAME_H - 8,
            [Paragraph(escape(breadcrumb), ps('card_category', fontName='Helvetica', fontSize=6.5, leading=8, textColor=SLATE)),
             Spacer(1, 3), Paragraph(name, s_card_name)], mode='shrink')
        card_rows = [[img_box], [details]]
        card_heights = [IMG_BOX_H, NAME_H]
        if show_prices:
            pr   = p.get('price') or 0
            unit = p.get('unit') or 'unit'
            if pr:
                price_txt = f'£{pr:,.2f} <font size=7 color="#64748b">/ {escape(str(unit))}</font>'
            else:
                price_txt = '<font size=8 color="#94a3b8">Price on request</font>'
            card_rows.append([Paragraph(price_txt, s_card_price)])
            card_heights.append(6.5*mm)
        card_rows.append([spec])
        card_heights.append(None)
        barcode = Paragraph('BARCODE  ' + escape(str(p.get('barcode') or '—')),
                            ps('barcode', fontName='Helvetica', fontSize=7, leading=10, textColor=SLATE))
        barcode_row = Table([[barcode]], colWidths=[CARD_W], style=[
            ('LEFTPADDING',(0,0),(-1,-1),8), ('RIGHTPADDING',(0,0),(-1,-1),8),
            ('TOPPADDING',(0,0),(-1,-1),3), ('BOTTOMPADDING',(0,0),(-1,-1),4)])
        card_rows.append([barcode_row])
        card_heights.append(None)
        card = Table(card_rows, colWidths=[CARD_W], rowHeights=card_heights)
        card.setStyle(TableStyle([
            ('BACKGROUND',   (0,0), (-1,-1), colors.white),
            ('LINEBELOW',    (0,-1), (-1,-1), 0.7, LINE),
            ('BACKGROUND', (0,2), (-1,-1), LIGHT),
            ('VALIGN',       (0,0), (-1,-1), 'TOP'),
            ('LEFTPADDING',  (0,0), (-1,-1), 0),
            ('RIGHTPADDING', (0,0), (-1,-1), 0),
            ('TOPPADDING',   (0,0), (-1,-1), 0),
            ('BOTTOMPADDING',(0,0), (-1,-1), 0),
            ('LEFTPADDING',  (0,1), (0,1),   8),   # name padding
            ('RIGHTPADDING', (0,1), (0,1),   8),
            ('TOPPADDING',   (0,1), (0,1),   6),
        ]))
        return card

    def _grid(prods):
        """Lay products out in rows of NCOLS cards; each row stays together."""
        flows = []
        for i in range(0, len(prods), NCOLS):
            chunk = prods[i:i+NCOLS]
            from xml.sax.saxutils import escape
            name_height = max([NAME_H] + [Paragraph(escape((p.get('name') or '').strip()), s_card_name).wrap(CARD_W - 16, 10000)[1] + 10 for p in chunk])
            cells, widths = [], []
            for j in range(NCOLS):
                cells.append(_product_card(chunk[j], name_height) if j < len(chunk) else '')
                widths.append(CARD_W)
                if j < NCOLS - 1:
                    cells.append('')
                    widths.append(GUT)
            row = Table([cells], colWidths=widths)
            row.setStyle(TableStyle([
                ('VALIGN',       (0,0), (-1,-1), 'TOP'),
                ('LEFTPADDING',  (0,0), (-1,-1), 0),
                ('RIGHTPADDING', (0,0), (-1,-1), 0),
                ('TOPPADDING',   (0,0), (-1,-1), 0),
                ('BOTTOMPADDING',(0,0), (-1,-1), 0),
            ]))
            flows.append(row)
        return flows

    # Walk the (already category→subcategory sorted) product list, splitting
    # it into contiguous (category, subcategory) groups. Each group gets its
    # own rows; a page break is forced only at a category change — within a
    # category, subcategory groups (and any row that doesn't fit) flow onto
    # the next page naturally via ReportLab's own layout, so content never
    # silently overflows off a fixed-size chunk the way manual pagination did.
    ordered = [p for cat in categories for p in products
               if (p.get('category') or 'Uncategorised') == cat]
    groups = []
    i = 0
    while i < len(ordered):
        cat = ordered[i].get('category') or 'Uncategorised'
        sub = ordered[i].get('subcategory') or ''
        items = []
        while i < len(ordered) and (ordered[i].get('category') or 'Uncategorised') == cat \
                and (ordered[i].get('subcategory') or '') == sub:
            items.append(ordered[i])
            i += 1
        groups.append((cat, sub, items))

    seen_categories = set()
    last_cat = None
    for cat, sub, items in groups:
        if cat != last_cat:
            if last_cat is not None:
                story.append(PageBreak())
            banner = _category_banner(cat)
            banner._toc_entries = [escape(cat)] if cat not in seen_categories else []
            seen_categories.add(cat)
            story.append(banner)
            story.append(Spacer(1, 4*mm))
            last_cat = cat
        for idx, row in enumerate(_grid(items)):
            # Bind the subcategory heading to its first row so it can't be stranded at a page bottom.
            block = [_subcategory_banner(sub), row] if (idx == 0 and sub) else [row]
            story.append(KeepTogether(block))
            story.append(Spacer(1, GUT))

    # multiBuild does two passes so TOC page numbers resolve correctly
    doc.title = 'NEON Trade Catalogue' if b2b else 'NEON Product Catalogue'
    doc.author = 'NEON'
    doc.multiBuild(story)
    prefix = "NEON_Trade_Catalogue" if b2b else "Product_Catalogue"
    fname = f"{prefix}_{date.today().strftime('%Y%m%d')}.pdf"
    return buf.getvalue(), fname


@app.route('/products/catalog/b2b.pdf', endpoint='catalog_b2b_pdf')
@app.route('/products/catalog/pdf')
def catalog_pdf_download():
    """Generate the branded print catalogue with full names and optional prices."""
    b2b = request.endpoint == 'catalog_b2b_pdf'
    data, fname = _build_catalog_pdf(b2b)
    download = b2b or request.args.get('download') == '1'
    resp = send_file(io.BytesIO(data), mimetype='application/pdf', download_name=fname, as_attachment=download)
    resp.headers['Cache-Control'] = 'private, no-store'
    return resp


# ── Public flipbook catalogue (no login, no prices) ──────────────────────────
# The trade (no-price) PDF takes ~5 s to build, so it's cached per worker and
# only rebuilt when something it shows changes (catalogue products, their
# order, or the company details). Browsers revalidate with the fingerprint as ETag.
_public_catalog_cache = {'fp': None, 'pdf': None}
_public_catalog_lock = threading.Lock()


def _catalog_fingerprint():
    with get_db() as db:
        row = db.execute("""SELECT md5(
              COALESCE((SELECT string_agg(row_to_json(p)::text, '|' ORDER BY p.id) FROM products p WHERE p.in_catalog=1), '')
            || COALESCE((SELECT string_agg(row_to_json(o)::text, '|' ORDER BY o.category) FROM catalog_category_order o), '')
            || COALESCE((SELECT string_agg(row_to_json(o)::text, '|' ORDER BY o.category, o.subcategory) FROM catalog_subcategory_order o), '')
            || COALESCE((SELECT string_agg(row_to_json(o)::text, '|' ORDER BY o.product_id) FROM catalog_product_order o), '')
            || COALESCE((SELECT string_agg(key || '=' || COALESCE(value, ''), '|' ORDER BY key) FROM settings WHERE key LIKE 'co%%'), '')
            || %s) AS fp""", (date.today().isoformat() + _catalog_code_rev(),)).fetchone()
    return row['fp']


def _catalog_code_rev():
    """Hash of the PDF builder's source, so a layout change also gives the PDF a new version."""
    rev = _public_catalog_cache.get('code_rev')
    if rev is None:
        import hashlib, inspect
        try:
            rev = hashlib.md5(inspect.getsource(_build_catalog_pdf).encode()).hexdigest()[:8]
        except (OSError, TypeError):
            rev = str(int(time.time()))
        _public_catalog_cache['code_rev'] = rev
    return rev


def _public_catalog_pdf():
    fp = _catalog_fingerprint()
    if _public_catalog_cache['fp'] != fp:
        with _public_catalog_lock:            # one build at a time; later requests reuse it
            if _public_catalog_cache['fp'] != fp:
                data, _ = _build_catalog_pdf(b2b=True)
                _public_catalog_cache.update(fp=fp, pdf=data)
    return _public_catalog_cache['pdf'], fp


@app.route('/catalogue')
def catalog_public():
    # The PDF link carries the fingerprint, so Cloudflare/browsers can cache each
    # version for good and a catalogue change simply produces a new link.
    return render_template('catalogue_flip.html', co=get_settings(), brand='NEON',
                           pdf_v=_catalog_fingerprint()[:12])


@app.route('/catalogue.pdf')
def catalog_public_pdf():
    data, fp = _public_catalog_pdf()
    name = f"NEON_Catalogue_{date.today().strftime('%Y%m%d')}.pdf"
    resp = send_file(io.BytesIO(data), mimetype='application/pdf', download_name=name,
                     as_attachment=request.args.get('download') == '1', etag=fp, conditional=True)
    if request.args.get('v') == fp[:12]:
        resp.headers['Cache-Control'] = 'public, max-age=31536000, immutable'
    else:
        resp.headers['Cache-Control'] = 'no-store'   # unversioned or out-of-date link: always fresh
    return resp



@app.route('/products/catalog/manage', methods=['GET', 'POST'])
@admin_required
def catalog_manage():
    with get_db() as db:
        if request.method == 'POST':
            checked = set(request.form.getlist('in_catalog'))
            all_ids = [r['id'] for r in db.execute("SELECT id FROM products").fetchall()]
            for pid in all_ids:
                db.execute("UPDATE products SET in_catalog=%s WHERE id=%s",
                           (1 if str(pid) in checked else 0, pid))
            # Save category order
            cat_order_list = request.form.getlist('cat_order[]')
            db.execute("DELETE FROM catalog_category_order")
            for idx, cat in enumerate(cat_order_list):
                db.execute("INSERT INTO catalog_category_order (category, sort_order) VALUES (%s,%s)",
                           (cat, idx))
            # Save subcategory order — each value is "category|||subcategory"
            sub_order_list = request.form.getlist('sub_order[]')
            db.execute("DELETE FROM catalog_subcategory_order")
            for idx, key in enumerate(sub_order_list):
                if '|||' in key:
                    c, s = key.split('|||', 1)
                    db.execute("INSERT INTO catalog_subcategory_order (category, subcategory, sort_order) VALUES (%s,%s,%s)",
                               (c, s, idx))
            # Save product order
            prod_order_list = request.form.getlist('prod_order[]')
            db.execute("DELETE FROM catalog_product_order")
            for idx, pid in enumerate(prod_order_list):
                if pid.isdigit():
                    db.execute("INSERT INTO catalog_product_order (product_id, sort_order) VALUES (%s,%s)",
                               (int(pid), idx))
            db.commit()
            flash('Catalog updated.', 'success')
            return redirect(url_for('product_catalog'))
        rows = db.execute(
            "SELECT id, name, sku, article, barcode, photo, category, COALESCE(subcategory,'') AS subcategory, in_catalog "
            "FROM products"
        ).fetchall()
        cat_order_rows = db.execute("SELECT category, sort_order FROM catalog_category_order ORDER BY sort_order").fetchall()
        cat_order = [r['category'] for r in cat_order_rows]
        sub_order_rows = db.execute("SELECT category, subcategory, sort_order FROM catalog_subcategory_order ORDER BY sort_order").fetchall()
        sub_order = {(r['category'], r['subcategory']): r['sort_order'] for r in sub_order_rows}
        prod_order_rows = db.execute("SELECT product_id, sort_order FROM catalog_product_order ORDER BY sort_order").fetchall()
        prod_order = {r['product_id']: r['sort_order'] for r in prod_order_rows}
    products = [dict(r) for r in rows]
    # group by category → subcategory, with products sorted by custom order
    cat_groups = {}
    for p in products:
        cat = p['category'] or 'Uncategorised'
        sub = p['subcategory'] or ''
        cat_groups.setdefault(cat, {}).setdefault(sub, []).append(p)
    # Sort products inside each subcategory by saved order
    for cat, subs in cat_groups.items():
        for sub, prods in subs.items():
            prods.sort(key=lambda p: (prod_order.get(p['id'], 9999), p['name'] or ''))
    # Sort categories: saved order first, then alphabetically
    ordered_cats = cat_order + sorted(c for c in cat_groups if c not in cat_order)
    # Sort subcategories inside each category
    cat_groups_sorted = {}
    for c in ordered_cats:
        if c not in cat_groups:
            continue
        subs = cat_groups[c]
        ordered_subs = sorted(subs.keys(), key=lambda s: (sub_order.get((c, s), 9999), s))
        cat_groups_sorted[c] = {s: subs[s] for s in ordered_subs}
    return render_template('catalog_manage.html', cat_groups=cat_groups_sorted,
                           total=len(products),
                           selected=sum(1 for p in products if p['in_catalog']))


@app.route('/categories')
def categories():
    with get_db() as db:
        all_cats = [dict(r) for r in db.execute("SELECT * FROM categories ORDER BY name").fetchall()]
        cat_counts = {r['category']: r['n'] for r in db.execute(
            "SELECT category, COUNT(*) AS n FROM products WHERE category != '' GROUP BY category"
        ).fetchall()}
        sub_counts = {r['subcategory']: r['n'] for r in db.execute(
            "SELECT subcategory, COUNT(*) AS n FROM products WHERE subcategory IS NOT NULL AND subcategory != '' GROUP BY subcategory"
        ).fetchall()}
    parents = [c for c in all_cats if not c['parent_id']]
    children = {}
    for c in all_cats:
        if c['parent_id']:
            children.setdefault(c['parent_id'], []).append(c)
    # Flat, depth-ordered list for the "nest under" dropdown (any depth)
    by_parent = {}
    for c in all_cats:
        by_parent.setdefault(c['parent_id'], []).append(c)
    cat_flat = []
    def _walk(pid, depth):
        for c in sorted(by_parent.get(pid, []), key=lambda x: (x['name'] or '').lower()):
            cat_flat.append({'id': c['id'], 'name': c['name'], 'depth': depth})
            _walk(c['id'], depth + 1)
    _walk(None, 0)
    parent_map = {c['id']: c['parent_id'] for c in all_cats}
    return render_template('categories.html', parents=parents, children=children,
                           cat_counts=cat_counts, sub_counts=sub_counts,
                           cat_flat=cat_flat, parent_map=parent_map)


@app.route('/categories/add', methods=['POST'])
@admin_required
def add_category():
    name = request.form.get('name', '').strip()
    parent_raw = request.form.get('parent_id') or ''
    parent_id = int(parent_raw) if parent_raw.strip().isdigit() else None
    is_ajax = request.headers.get('X-Requested-With') == 'XMLHttpRequest' or request.args.get('ajax')
    if name:
        with get_db() as db:
            try:
                cur = db.execute("INSERT INTO categories(name,description,parent_id) VALUES(%s,%s,%s) RETURNING id",
                                 (name, request.form.get('description', ''), parent_id))
                new_id = cur.fetchone()['id']
                db.commit()
                if is_ajax:
                    return jsonify({'ok': True, 'id': new_id, 'name': name,
                                    'parent_id': parent_id})
                flash('Subcategory added' if parent_id else 'Category added', 'success')
                return redirect(url_for('categories'))
            except Exception as e:
                db.rollback()
                msg = 'A category with that name already exists here' if 'unique' in str(e).lower() or 'duplicate' in str(e).lower() else f'Could not add: {e}'
                if is_ajax:
                    return jsonify({'ok': False, 'error': msg}), 400
                flash(msg, 'error')
    if is_ajax:
        return jsonify({'ok': False, 'error': 'Name required'}), 400
    return redirect(url_for('categories'))


@app.route('/categories/rename/<int:cid>', methods=['POST'])
@admin_required
def rename_category(cid):
    new_name = request.form.get('name', '').strip()
    new_desc = request.form.get('description', '').strip()
    # '' / 'none' means top-level; otherwise the id of the parent to nest under
    parent_raw = (request.form.get('parent_id') or '').strip()
    new_parent = int(parent_raw) if parent_raw.isdigit() else None
    if not new_name:
        flash('Name cannot be empty', 'error')
        return redirect(url_for('categories'))
    with get_db() as db:
        row = db.execute("SELECT * FROM categories WHERE id=%s", (cid,)).fetchone()
        if not row:
            flash('Category not found', 'error')
            return redirect(url_for('categories'))
        old_name = row['name']
        old_parent = row['parent_id']

        # ── Rename (name + description) ──
        db.execute("UPDATE categories SET name=%s, description=%s WHERE id=%s", (new_name, new_desc, cid))
        if old_parent:
            db.execute("UPDATE products SET subcategory=%s WHERE subcategory=%s", (new_name, old_name))
        else:
            db.execute("UPDATE products SET category=%s WHERE category=%s", (new_name, old_name))
            db.execute("UPDATE catalog_category_order SET category=%s WHERE category=%s", (new_name, old_name))

        # ── Re-parent (move under another category, at any depth) ──
        if new_parent != old_parent:
            err = None
            np_row = None
            if new_parent is not None:
                np_row = db.execute("SELECT id, name, parent_id FROM categories WHERE id=%s", (new_parent,)).fetchone()
                if new_parent == cid:
                    err = "A category can't be its own parent."
                elif not np_row:
                    err = "Parent category not found."
                else:
                    # Cycle guard: the chosen parent must not be a descendant of this category
                    anc = np_row['parent_id']
                    while anc is not None:
                        if anc == cid:
                            err = "You can't nest a category under one of its own subcategories."
                            break
                        arow = db.execute("SELECT parent_id FROM categories WHERE id=%s", (anc,)).fetchone()
                        anc = arow['parent_id'] if arow else None
            if err:
                db.commit()  # keep the rename, skip the move
                flash(err, 'error')
                return redirect(url_for('categories'))

            np_toplevel  = (np_row is not None) and (not np_row['parent_id'])
            has_children = db.execute("SELECT 1 FROM categories WHERE parent_id=%s LIMIT 1", (cid,)).fetchone() is not None
            db.execute("UPDATE categories SET parent_id=%s WHERE id=%s", (new_parent, cid))

            # Products only carry 2 levels (category + subcategory), so re-tag them
            # only for the clean 2-level moves; deeper nesting is organisational.
            if old_parent is None and new_parent is not None and np_toplevel and not has_children:
                # A real top-level category → subcategory of a top-level parent
                db.execute("UPDATE products SET category=%s, subcategory=%s WHERE category=%s AND (subcategory IS NULL OR subcategory='')",
                           (np_row['name'], new_name, new_name))
                db.execute("DELETE FROM catalog_category_order WHERE category=%s", (new_name,))
            elif old_parent is not None and new_parent is None:
                # Subcategory → top-level: its products become their own category
                db.execute("UPDATE products SET category=%s, subcategory='' WHERE subcategory=%s",
                           (new_name, new_name))
            elif old_parent is not None and new_parent is not None and np_toplevel:
                # Subcategory → a different top-level parent: repoint the category label
                db.execute("UPDATE products SET category=%s WHERE subcategory=%s", (np_row['name'], new_name))
        db.commit()
    flash('Category updated', 'success')
    return redirect(url_for('categories'))


@app.route('/categories/delete/<int:cid>', methods=['POST'])
@superadmin_required
def delete_category(cid):
    with get_db() as db:
        db.execute("DELETE FROM categories WHERE id=%s", (cid,))
        db.commit()
    flash('Category deleted', 'success')
    return redirect(url_for('categories'))


def _prepare_product_image(img):
    """Apply camera orientation and normalize alpha before resampling."""
    from PIL import ImageOps
    img = ImageOps.exif_transpose(img)
    transparent = 'A' in img.getbands() or 'transparency' in img.info
    return img.convert('RGBA' if transparent else 'RGB')


def _encode_product_image(img):
    """Preserve alpha (including palette transparency); compress opaque photos."""
    transparent = 'A' in img.getbands() or 'transparency' in img.info
    buf = io.BytesIO()
    if transparent:
        img.convert('RGBA').save(buf, 'PNG', optimize=True)
        extension = 'png'
    else:
        img.convert('RGB').save(buf, 'JPEG', quality=82, optimize=True)
        extension = 'jpg'
    buf.seek(0)
    return buf, extension


PRODUCT_IMAGE_MAX = 1200

def _bound_product_image(img, max_size=PRODUCT_IMAGE_MAX):
    """Bound the image to max_size on its longer side, keeping its natural
    aspect ratio — no padding, no forced square. (Previously this padded
    onto a white square canvas, but that baked permanent white bars into any
    photo that wasn't already close to square, e.g. wide product lineups.)"""
    fitted = img.copy()
    if max(fitted.size) > max_size:
        from PIL import Image
        fitted.thumbnail((max_size, max_size), Image.LANCZOS)
    return fitted


def _encode_product_upload(img):
    """Bound to a max size preserving aspect ratio, then keep the smallest encoding."""
    img = _bound_product_image(img)
    baseline, extension = _encode_product_image(img)
    compact = io.BytesIO()
    img.save(compact, 'WEBP', quality=82, method=4)
    if compact.tell() < baseline.getbuffer().nbytes:
        compact.seek(0)
        return compact, 'webp'
    return baseline, extension


def _save_photo(file):
    if file and file.filename and allowed_file(file.filename):
        from PIL import Image
        img = _prepare_product_image(Image.open(file.stream))
        buf, extension = _encode_product_upload(img)
        filename = f"{uuid.uuid4().hex}.{extension}"
        with open(os.path.join(UPLOAD_FOLDER, filename), 'wb') as f:
            f.write(buf.read())
        return filename
    return None


def _save_photo_bytes(data):
    """Save raw image bytes (e.g. an image embedded in a spreadsheet) as a product
    photo. Returns the local filename, or None on failure."""
    if not data:
        return None
    try:
        from PIL import Image
        img = _prepare_product_image(Image.open(io.BytesIO(data)))
        buf, extension = _encode_product_upload(img)
        filename = f"{uuid.uuid4().hex}.{extension}"
        with open(os.path.join(UPLOAD_FOLDER, filename), 'wb') as f:
            f.write(buf.read())
        return filename
    except Exception:
        return None


def _product_fields(form):
    l = float(form.get('length') or 0)
    w = float(form.get('width') or 0)
    h = float(form.get('height') or 0)
    # Prefer CBM computed from carton dimensions; if none were given, keep the
    # CBM the user typed in directly (they have the volume but not the size).
    calc_cbm = round(l * w * h / 1_000_000, 6)  # cm → m³
    cbm = calc_cbm if calc_cbm > 0 else round(float(form.get('cbm') or 0), 6)
    return (
        form.get('sku', ''), form.get('barcode', ''), form['name'],
        form.get('category', ''), form.get('subcategory', ''), form.get('unit', 'pcs'),
        float(form.get('cost') or 0), float(form.get('price') or 0),
        float(form.get('min_stock') or 0), form.get('description', ''),
        l, w, h, float(form.get('weight') or 0), cbm,
        float(form.get('carton_qty') or 0),
        float(form.get('ctn_price') or 0),
        float(form.get('china_price') or 0),
        (form.get('china_currency') or 'RMB').upper(),
        form.get('subsubcategory', ''),
    )


@app.route('/products/add', methods=['GET', 'POST'])
@admin_required
def add_product():
    with get_db() as db:
        warehouses = db.execute("SELECT * FROM warehouses").fetchall()
        cats = db.execute("SELECT * FROM categories WHERE parent_id IS NULL ORDER BY name").fetchall()
        subcats = db.execute("SELECT * FROM categories WHERE parent_id IS NOT NULL ORDER BY name").fetchall()
    if request.method == 'POST':
        try:
            fields = _product_fields(request.form)
            quantities = {w['id']: float(request.form.get(f'stock_{w["id"]}') or 0) for w in warehouses}
        except (ValueError, TypeError):
            flash('Please enter valid numbers for prices, dimensions and stock quantities.', 'error')
            return render_template('product_form.html', product=request.form.to_dict(), warehouses=warehouses,
                stock={w['id']: request.form.get(f'stock_{w["id"]}', '') for w in warehouses},
                cats=cats, subcats=subcats, next_url=request.form.get('next')), 400
        try:
            photo = _save_photo(request.files.get('photo'))
        except Exception:
            app.logger.exception('Product photo upload failed before saving product')
            flash('The photo could not be uploaded. Your product has not been saved. Your details are kept below; please select the image again and retry, or save without a photo.', 'error')
            return render_template('product_form.html', product=request.form.to_dict(), warehouses=warehouses,
                stock=quantities, cats=cats, subcats=subcats, next_url=request.form.get('next')), 422
        with get_db() as db:
            cur = db.execute(
                "INSERT INTO products(sku,barcode,name,category,subcategory,unit,cost,price,min_stock,description,length,width,height,weight,cbm,carton_qty,ctn_price,china_price,china_currency,subsubcategory,photo) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                fields + (photo or '',)
            )
            pid = cur.fetchone()['id']
            db.execute("UPDATE products SET article=%s WHERE id=%s", (request.form.get('article', '').strip(), pid))
            for w in warehouses:
                db.execute("INSERT INTO stock VALUES(%s,%s,%s)", (pid, w['id'], quantities[w['id']]))
            db.commit()
        flash('Product added', 'success')
        next_url = request.form.get('next') or url_for('products')
        return redirect(next_url)
    next_url = request.args.get('next') or request.referrer or url_for('products')
    return render_template('product_form.html', product=None, warehouses=warehouses, stock={}, cats=cats, subcats=subcats, next_url=next_url)


@app.route('/products/edit/<int:pid>', methods=['GET', 'POST'])
@admin_required
def edit_product(pid):
    with get_db() as db:
        p = db.execute("SELECT * FROM products WHERE id=%s", (pid,)).fetchone()
        warehouses = db.execute("SELECT * FROM warehouses").fetchall()
        cats = db.execute("SELECT * FROM categories WHERE parent_id IS NULL ORDER BY name").fetchall()
        subcats = db.execute("SELECT * FROM categories WHERE parent_id IS NOT NULL ORDER BY name").fetchall()
        stock = {r['warehouse_id']: r['qty'] for r in db.execute("SELECT * FROM stock WHERE product_id=%s", (pid,)).fetchall()}
        if request.method == 'POST':
            photo = _save_photo(request.files.get('photo'))
            fields = _product_fields(request.form)
            photo_val = photo if photo else (dict(p).get('photo') or '')
            if not photo and request.form.get('remove_photo') == '1':
                photo_val = ''   # "Remove photo" on the edit page
            db.execute(
                "UPDATE products SET sku=%s,barcode=%s,name=%s,category=%s,subcategory=%s,unit=%s,cost=%s,price=%s,min_stock=%s,description=%s,length=%s,width=%s,height=%s,weight=%s,cbm=%s,carton_qty=%s,ctn_price=%s,china_price=%s,china_currency=%s,subsubcategory=%s,photo=%s WHERE id=%s",
                fields + (photo_val, pid)
            )
            db.execute("UPDATE products SET article=%s WHERE id=%s", (request.form.get('article', '').strip(), pid))
            for w in warehouses:
                db.execute("INSERT INTO stock VALUES(%s,%s,%s) ON CONFLICT (product_id, warehouse_id) DO UPDATE SET qty=EXCLUDED.qty", (pid, w['id'], float(request.form.get(f'stock_{w["id"]}') or 0)))
            db.commit()
            flash('Product updated', 'success')
            next_url = request.form.get('next') or url_for('products')
            return redirect(next_url)
    next_url = request.args.get('next') or request.referrer or url_for('products')
    return render_template('product_form.html', product=p, warehouses=warehouses, stock=stock, cats=cats, subcats=subcats, next_url=next_url)


@app.route('/products/duplicate/<int:pid>', methods=['POST'])
@admin_required
def duplicate_product(pid):
    with get_db() as db:
        p = db.execute("SELECT * FROM products WHERE id=%s", (pid,)).fetchone()
        cur = db.execute(
            "INSERT INTO products(sku,barcode,name,category,subcategory,unit,cost,price,min_stock,description,length,width,height,weight,cbm,carton_qty,ctn_price,china_price,china_currency,subsubcategory,photo) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
            ('', p['barcode'], p['name'] + ' (Copy)', p['category'], p['subcategory'] or '', p['unit'], p['cost'], p['price'],
             p['min_stock'], p['description'], p['length'], p['width'], p['height'],
             p['weight'], p['cbm'], p['carton_qty'],
             (dict(p).get('ctn_price') or 0),
             (dict(p).get('china_price') or 0),
             (dict(p).get('china_currency') or 'RMB'),
             (dict(p).get('subsubcategory') or ''),
             p['photo']))
        new_id = cur.fetchone()['id']
        db.execute("UPDATE products SET article=%s WHERE id=%s", (dict(p).get('article') or '', new_id))
        db.commit()
    flash('Product duplicated — update the name and SKU as needed', 'success')
    return redirect(url_for('edit_product', pid=new_id))


@app.route('/products/delete/<int:pid>', methods=['POST'])
@superadmin_required
def delete_product(pid):
    try:
        with get_db() as db:
            db.execute("DELETE FROM products WHERE id=%s", (pid,))
            db.commit()
        flash('Product deleted', 'success')
    except Exception:
        flash('Cannot delete — this product is used in existing sales, purchases, or other documents.', 'error')
    return redirect(url_for('products'))


@app.route('/products/bulk', methods=['POST'])
@admin_required
def bulk_products():
    ids = request.form.getlist('ids[]')
    action = request.form.get('action')
    if not ids:
        return redirect(url_for('products'))
    with get_db() as db:
        if action == 'delete':
            deleted, failed = 0, 0
            for pid in ids:
                try:
                    db.execute("DELETE FROM products WHERE id=%s", (pid,))
                    deleted += 1
                except Exception:
                    failed += 1
            db.commit()
            flash(f'{deleted} product(s) deleted' + (f', {failed} skipped (in use)' if failed else ''), 'success')
        elif action == 'edit':
            fields, params = [], []
            if request.form.get('category') not in (None, ''):
                fields.append('category=%s'); params.append(request.form['category'])
            if request.form.get('subcategory') not in (None, ''):
                fields.append('subcategory=%s'); params.append(request.form['subcategory'])
            if request.form.get('subsubcategory') not in (None, ''):
                fields.append('subsubcategory=%s'); params.append(request.form['subsubcategory'])
            price_adj = request.form.get('price_adj', '').strip()
            if price_adj:
                adj = float(price_adj)
                fields.append('price=ROUND(price*(1+%s/100),3)'); params.append(adj)
                fields.append('cost=ROUND(cost*(1+%s/100),3)'); params.append(adj)
            if request.form.get('min_stock', '').strip():
                fields.append('min_stock=%s'); params.append(float(request.form['min_stock']))
            if fields:
                for pid in ids:
                    db.execute(f"UPDATE products SET {','.join(fields)} WHERE id=%s", params + [pid])
            # Name prefix / suffix / find-replace — applied per-product.
            # Prefix gets an automatic trailing space, suffix an automatic leading space.
            name_prefix = request.form.get('name_prefix', '').strip()
            name_suffix = request.form.get('name_suffix', '').strip()
            name_find   = request.form.get('name_find', '')
            name_replace = request.form.get('name_replace', '')
            if name_prefix or name_suffix or name_find:
                rows = db.execute(
                    f"SELECT id, name FROM products WHERE id IN ({','.join(['%s']*len(ids))})", ids
                ).fetchall()
                for r in rows:
                    nm = r['name'] or ''
                    new = nm
                    # Find & replace first (case-insensitive), so it can undo a wrong prefix/suffix
                    if name_find:
                        new = re.sub(re.escape(name_find), name_replace, new, flags=re.IGNORECASE)
                    if name_prefix and not new.lower().startswith(name_prefix.lower()):
                        new = f"{name_prefix} {new.lstrip()}"
                    if name_suffix and not new.lower().rstrip().endswith(name_suffix.lower()):
                        new = f"{new.rstrip()} {name_suffix}"
                    new = re.sub(r'\s{2,}', ' ', new).strip()  # collapse any accidental double spaces
                    if new and new != nm:
                        db.execute("UPDATE products SET name=%s WHERE id=%s", (new, r['id']))
            db.commit()
            flash(f'{len(ids)} product(s) updated', 'success')
    return redirect(url_for('products'))


@app.route('/products/labels')
def product_labels():
    """Label picker: choose products and how many labels of each."""
    pre = {int(x) for x in request.args.get('ids', '').split(',') if x.strip().isdigit()}
    with get_db() as db:
        products = db.execute("""SELECT id, name, sku, article, barcode, price, category
                                 FROM products ORDER BY LOWER(name)""").fetchall()
    return render_template('labels_picker.html', products=products, pre=pre, per_sheet=44)


@app.route('/products/labels/pdf', methods=['POST'])
def product_labels_pdf():
    code = request.form.get('code', 'barcode')
    if code not in ('barcode', 'sku', 'article'):
        code = 'barcode'
    show_price = bool(request.form.get('show_price'))
    borders = bool(request.form.get('borders'))
    start = max(1, min(44, request.form.get('start', type=int) or 1))
    counts = {}
    for k, v in request.form.items():
        if k.startswith('qty_') and k[4:].isdigit():
            try:
                n = int(float(v or 0))
            except ValueError:
                n = 0
            if n > 0:
                counts[int(k[4:])] = min(n, 2000)
    if not counts:
        flash('Choose at least one product and how many labels to print', 'error')
        return redirect(url_for('product_labels'))
    with get_db() as db:
        rows = {r['id']: dict(r) for r in db.execute(
            "SELECT id, name, sku, article, barcode, price FROM products WHERE id = ANY(%s)",
            (list(counts),)).fetchall()}
    labels = []
    for pid in [k for k in counts if k in rows]:     # keep the order they were listed in
        labels += [rows[pid]] * counts[pid]
    pdf = generate_labels_pdf(labels, code=code, show_price=show_price, start=start, borders=borders)
    return send_file(io.BytesIO(pdf), mimetype='application/pdf', download_name='product-labels.pdf')


@app.route('/products/export.xlsx')
@admin_required
def export_products_xlsx():
    import openpyxl
    from openpyxl.styles import Font, PatternFill
    headers = ['id', 'name*', 'sku', 'article', 'barcode', 'category', 'subcategory', 'subsubcategory', 'unit', 'cost', 'price', 'min_stock',
               'length_cm', 'width_cm', 'height_cm', 'weight_kg', 'carton_qty', 'description', 'image_url']
    with get_db() as db:
        rows = db.execute("""SELECT id, name, sku, article, barcode, category, subcategory, subsubcategory, unit,
                                    cost, price, min_stock, length, width, height, weight,
                                    carton_qty, description, photo
                             FROM products ORDER BY name""").fetchall()
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = 'Products'
    ws.append(headers)
    for cell in ws[1]:
        cell.font = Font(bold=True)
        cell.fill = PatternFill('solid', fgColor='D9E1F2')
    for r in rows:
        img = r['photo'] or ''
        if img and not img.lower().startswith(('http://', 'https://')):
            img = ''  # local files can't round-trip through Excel
        ws.append([r['id'], r['name'], r['sku'], r['article'] or '', r['barcode'], r['category'], r['subcategory'], r['subsubcategory'],
                   r['unit'], r['cost'], r['price'], r['min_stock'],
                   r['length'], r['width'], r['height'], r['weight'],
                   r['carton_qty'], r['description'], img])
    for col in ws.columns:
        ws.column_dimensions[col[0].column_letter].width = max(len(str(col[0].value or '')), 12) + 2
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return send_file(buf, mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                     download_name='products_export.xlsx', as_attachment=True)


@app.route('/products/import-template')
@admin_required
def products_import_template():
    import openpyxl
    from openpyxl.styles import Font, PatternFill
    from openpyxl.worksheet.datavalidation import DataValidation
    with get_db() as db:
        categories = [r['category'] for r in db.execute("SELECT DISTINCT category FROM products WHERE category!='' ORDER BY category").fetchall()]
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = 'Products'
    headers = ['id', 'name*', 'sku', 'article', 'barcode', 'category', 'subcategory', 'subsubcategory', 'unit', 'cost', 'price', 'min_stock', 'length_cm', 'width_cm', 'height_cm', 'weight_kg', 'carton_qty', 'description', 'image_url']
    ws.append(headers)
    for cell in ws[1]:
        cell.font = Font(bold=True)
        cell.fill = PatternFill('solid', fgColor='D9E1F2')
    ws.append(['', 'Example Product', 'SKU001', 'DK8581', '1234567890123', categories[0] if categories else '', '', '', 'pcs', 10.00, 15.00, 5, 30, 20, 10, 0.5, 12, 'Optional description', 'https://example.com/photo.jpg'])
    if categories:
        # Put category list on a hidden sheet and reference it for dropdown
        ref_ws = wb.create_sheet('_categories')
        for i, cat in enumerate(categories, 1):
            ref_ws.cell(row=i, column=1, value=cat)
        ref_ws.sheet_state = 'hidden'
        cat_col = headers.index('category') + 1
        from openpyxl.utils import get_column_letter
        cat_letter = get_column_letter(cat_col)
        dv = DataValidation(
            type='list',
            formula1=f'_categories!$A$1:$A${len(categories)}',
            allow_blank=True,
            showDropDown=False
        )
        dv.sqref = f'{cat_letter}2:{cat_letter}1000'
        ws.add_data_validation(dv)
    for col in ws.columns:
        ws.column_dimensions[col[0].column_letter].width = max(len(str(col[0].value or '')), 12) + 2
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return send_file(buf, mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                     download_name='products_import_template.xlsx', as_attachment=True)


@app.route('/products/import', methods=['GET', 'POST'])
@admin_required
def import_products():
    if request.method == 'POST':
        f = request.files.get('file')
        fname = (f.filename or '').lower() if f else ''
        if not f or not (fname.endswith('.xlsx') or fname.endswith('.csv')):
            flash('Please upload an .xlsx or .csv file', 'error')
            return redirect(url_for('import_products'))

        # Read rows as a list-of-lists from either xlsx or csv
        try:
            if fname.endswith('.csv'):
                import csv, io as _io
                raw = f.read()
                text = raw.decode('utf-8-sig', errors='replace')  # handles Excel BOM
                rows = [r for r in csv.reader(_io.StringIO(text))]
                row_images = {}
            else:
                import openpyxl
                wb = openpyxl.load_workbook(f, data_only=True)
                ws = wb.active
                rows = [list(r) for r in ws.iter_rows(values_only=True)]
                # Pictures embedded (placed over cells) in the sheet, keyed by their
                # anchor row (0-based, matching the rows[] index). Best-effort.
                row_images = {}
                for _img in getattr(ws, '_images', []):
                    try:
                        r = _img.anchor._from.row
                        data = None
                        for _attr in ('_data', 'ref'):
                            _v = getattr(_img, _attr, None)
                            if callable(_v):
                                data = _v(); break
                            if hasattr(_v, 'getvalue'):
                                data = _v.getvalue(); break
                            if isinstance(_v, (bytes, bytearray)):
                                data = bytes(_v); break
                        if data and r not in row_images:
                            row_images[r] = data
                    except Exception:
                        continue
        except Exception as e:
            flash(f'Could not read the file: {e}', 'error')
            return redirect(url_for('import_products'))

        if len(rows) < 2:
            flash('File has no data rows', 'error')
            return redirect(url_for('import_products'))

        # Normalise header names
        raw_headers = [str(h).strip().lower().rstrip('*').replace(' ', '_') if h not in (None, '') else '' for h in rows[0]]
        col = {h: i for i, h in enumerate(raw_headers)}

        def get(row, key, default=''):
            i = col.get(key)
            v = row[i] if i is not None and i < len(row) else None
            return v if v is not None else default

        def num(row, key):
            v = str(get(row, key, '') or '').strip().replace(',', '')
            try:
                return float(v) if v else 0.0
            except ValueError:
                return 0.0

        added, updated, skipped = 0, 0, 0
        with get_db() as db:
            warehouses = db.execute("SELECT id FROM warehouses").fetchall()
            for ridx, row in enumerate(rows):
                if ridx == 0:
                    continue  # header row
                if not any(str(c).strip() for c in row if c is not None):
                    continue  # blank line
                name = str(get(row, 'name', '') or '').strip()
                if not name:
                    skipped += 1
                    continue

                # Match existing product by id → sku → barcode; else insert new
                existing = None
                id_val  = str(get(row, 'id', '') or '').strip()
                sku_val = str(get(row, 'sku', '') or '').strip()
                bc_val  = str(get(row, 'barcode', '') or '').strip()
                if id_val:
                    try:
                        existing = db.execute("SELECT id FROM products WHERE id=%s", (int(float(id_val)),)).fetchone()
                    except (TypeError, ValueError):
                        existing = None
                if not existing and sku_val:
                    existing = db.execute("SELECT id FROM products WHERE sku=%s AND sku!=''", (sku_val,)).fetchone()
                if not existing and bc_val:
                    existing = db.execute("SELECT id FROM products WHERE barcode=%s AND barcode!=''", (bc_val,)).fetchone()

                l, w, h = num(row, 'length_cm'), num(row, 'width_cm'), num(row, 'height_cm')
                cbm = round(l * w * h / 1_000_000, 6)
                img = str(get(row, 'image_url', '') or get(row, 'image', '') or get(row, 'photo', '') or '').strip()
                if img and not img.lower().startswith(('http://', 'https://')):
                    img = ''
                # Auto-convert Google Drive share links to direct-view URLs
                if img and 'drive.google.com' in img.lower():
                    import re as _re
                    m = _re.search(r'/d/([a-zA-Z0-9_-]{20,})', img) or _re.search(r'[?&]id=([a-zA-Z0-9_-]{20,})', img)
                    if m:
                        img = f'https://drive.google.com/uc?export=view&id={m.group(1)}'
                # No URL given but a picture is embedded on this row → upload it
                if not img and ridx in row_images:
                    saved = _save_photo_bytes(row_images[ridx])
                    if saved:
                        img = saved

                base_fields = (
                    name, sku_val, bc_val,
                    str(get(row, 'category', '') or ''), str(get(row, 'subcategory', '') or ''),
                    str(get(row, 'subsubcategory', '') or ''),
                    str(get(row, 'unit', 'pcs') or 'pcs'),
                    num(row, 'cost'), num(row, 'price'), num(row, 'min_stock'),
                    l, w, h, num(row, 'weight_kg'), cbm,
                    num(row, 'carton_qty'),
                    str(get(row, 'description', '') or ''),
                )

                if existing:
                    # Update; keep existing photo if the row leaves image_url blank
                    db.execute(
                        "UPDATE products SET name=%s, sku=%s, barcode=%s, category=%s, subcategory=%s, subsubcategory=%s, unit=%s, "
                        "cost=%s, price=%s, min_stock=%s, length=%s, width=%s, height=%s, weight=%s, cbm=%s, "
                        "carton_qty=%s, description=%s, photo=CASE WHEN %s='' THEN photo ELSE %s END WHERE id=%s",
                        base_fields + (img, img, existing['id']))
                    if 'article' in col:
                        db.execute("UPDATE products SET article=%s WHERE id=%s",
                                   (str(get(row, 'article', '') or '').strip(), existing['id']))
                    updated += 1
                else:
                    cur = db.execute(
                        "INSERT INTO products(name,sku,barcode,category,subcategory,subsubcategory,unit,cost,price,min_stock,length,width,height,weight,cbm,carton_qty,description,photo) "
                        "VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                        base_fields + (img,))
                    pid = cur.fetchone()['id']
                    if 'article' in col:
                        db.execute("UPDATE products SET article=%s WHERE id=%s", (str(get(row, 'article', '') or '').strip(), pid))
                    for wh in warehouses:
                        db.execute("INSERT INTO stock(product_id,warehouse_id,qty) VALUES(%s,%s,0) ON CONFLICT DO NOTHING",
                                   (pid, wh['id']))
                    added += 1
            db.commit()
        parts = []
        if added:   parts.append(f'{added} added')
        if updated: parts.append(f'{updated} updated')
        if skipped: parts.append(f'{skipped} skipped (no name)')
        flash('Import done: ' + (', '.join(parts) if parts else 'no rows processed'), 'success')
        return redirect(url_for('products'))
    return render_template('product_import.html')


@app.route('/products/barcode')
def barcode_lookup():
    bc = request.args.get('q', '')
    with get_db() as db:
        p = db.execute("SELECT * FROM products WHERE barcode=%s OR sku=%s", (bc, bc)).fetchone()
    if p:
        return jsonify({'found': True, 'id': p['id'], 'name': p['name'], 'price': p['price'],
                        'sku': p['sku'], 'unit': p['unit'], 'carton_qty': p['carton_qty'] or 0})
    return jsonify({'found': False})


# ── Write-offs ────────────────────────────────────────────────────────────────

@app.route('/writeoffs')
def writeoffs():
    with get_db() as db:
        rows = db.execute("""SELECT w.*, wh.name as wh_name FROM writeoffs w
            LEFT JOIN warehouses wh ON wh.id=w.warehouse_id ORDER BY doc_date DESC""").fetchall()
    return render_template('writeoffs.html', writeoffs=rows)


@app.route('/writeoffs/add', methods=['GET', 'POST'])
@admin_required
def add_writeoff():
    with get_db() as db:
        warehouses = db.execute("SELECT * FROM warehouses").fetchall()
        products = [dict(r) for r in db.execute("SELECT p.*, COALESCE((SELECT SUM(qty) FROM stock WHERE product_id=p.id), 0) as stock_total FROM products p ORDER BY p.name").fetchall()]
        if request.method == 'POST':
            pids = request.form.getlist('product_id[]')
            qtys = request.form.getlist('qty[]')
            wid = int(request.form['warehouse_id'])
            errors = []
            for pid, qty in zip(pids, qtys):
                if pid and float(qty) > 0:
                    avail = db.execute("SELECT qty FROM stock WHERE product_id=%s AND warehouse_id=%s", (int(pid), wid)).fetchone()
                    if not avail or avail['qty'] < float(qty):
                        pname = db.execute("SELECT name FROM products WHERE id=%s", (int(pid),)).fetchone()['name']
                        errors.append(f'Not enough stock for {pname}')
            if errors:
                for e in errors: flash(e, 'error')
                return render_template('writeoff_form.html', warehouses=warehouses, products=products, today=date.today().isoformat())
            num = next_num('WO', 'writeoffs')
            cur = db.execute("INSERT INTO writeoffs(num,doc_date,warehouse_id,reason,notes,total_cost) VALUES(%s,%s,%s,%s,%s,0) RETURNING id",
                (num, request.form['doc_date'], wid, request.form.get('reason',''), request.form.get('notes','')))
            wo_id = cur.fetchone()['id']
            total_cost = 0
            for pid, qty in zip(pids, qtys):
                if pid and float(qty) > 0:
                    cost = db.execute("SELECT cost FROM products WHERE id=%s", (int(pid),)).fetchone()['cost']
                    db.execute("INSERT INTO writeoff_items(writeoff_id,product_id,qty,cost) VALUES(%s,%s,%s,%s)", (wo_id, int(pid), float(qty), cost))
                    db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s", (float(qty), int(pid), wid))
                    total_cost += float(qty) * cost
            db.execute("UPDATE writeoffs SET total_cost=%s WHERE id=%s", (total_cost, wo_id))
            db.commit()
            flash(f'Write-off {num} created', 'success')
            return redirect(url_for('writeoffs'))
    return render_template('writeoff_form.html', warehouses=warehouses, products=products, today=date.today().isoformat())


@app.route('/writeoffs/<int:wid>')
def view_writeoff(wid):
    with get_db() as db:
        w = db.execute("SELECT wo.*, wh.name as wh_name FROM writeoffs wo LEFT JOIN warehouses wh ON wh.id=wo.warehouse_id WHERE wo.id=%s", (wid,)).fetchone()
        items = db.execute("SELECT wi.*, p.name as product_name, p.unit FROM writeoff_items wi JOIN products p ON p.id=wi.product_id WHERE wi.writeoff_id=%s", (wid,)).fetchall()
    return render_template('writeoff_view.html', writeoff=w, items=items)


# ── Inventory Counts ──────────────────────────────────────────────────────────

@app.route('/inventory')
def inventory_counts():
    with get_db() as db:
        rows = db.execute("""SELECT ic.*, wh.name as wh_name FROM inventory_counts ic
            LEFT JOIN warehouses wh ON wh.id=ic.warehouse_id ORDER BY doc_date DESC""").fetchall()
    return render_template('inventory_counts.html', counts=rows)


@app.route('/inventory/add', methods=['GET', 'POST'])
@admin_required
def add_inventory_count():
    with get_db() as db:
        warehouses = db.execute("SELECT * FROM warehouses").fetchall()
        if request.method == 'POST':
            wid = int(request.form['warehouse_id'])
            num = next_num('INV', 'inventory_counts')
            cur = db.execute("INSERT INTO inventory_counts(num,doc_date,warehouse_id,status,notes) VALUES(%s,%s,%s,%s,%s) RETURNING id",
                (num, request.form['doc_date'], wid, 'draft', request.form.get('notes','')))
            count_id = cur.fetchone()['id']
            prods = db.execute("SELECT p.id, COALESCE(s.qty,0) as qty FROM products p LEFT JOIN stock s ON s.product_id=p.id AND s.warehouse_id=%s", (wid,)).fetchall()
            for p in prods:
                db.execute("INSERT INTO inventory_count_items(count_id,product_id,qty_system,qty_actual) VALUES(%s,%s,%s,%s)",
                    (count_id, p['id'], p['qty'], p['qty']))
            db.commit()
            return redirect(url_for('edit_inventory_count', cid=count_id))
    return render_template('inventory_count_form.html', warehouses=warehouses, today=date.today().isoformat())


@app.route('/inventory/<int:cid>', methods=['GET', 'POST'])
@admin_required
def edit_inventory_count(cid):
    with get_db() as db:
        count = db.execute("SELECT ic.*, wh.name as wh_name FROM inventory_counts ic LEFT JOIN warehouses wh ON wh.id=ic.warehouse_id WHERE ic.id=%s", (cid,)).fetchone()
        items = db.execute("SELECT ici.*, p.name as product_name, p.sku, p.unit FROM inventory_count_items ici JOIN products p ON p.id=ici.product_id WHERE ici.count_id=%s", (cid,)).fetchall()
        if request.method == 'POST' and count['status'] == 'draft':
            for item in items:
                actual = float(request.form.get(f'actual_{item["id"]}', item['qty_system']))
                db.execute("UPDATE inventory_count_items SET qty_actual=%s WHERE id=%s", (actual, item['id']))
            if request.form.get('action') == 'apply':
                for item in items:
                    actual = float(request.form.get(f'actual_{item["id"]}', item['qty_system']))
                    db.execute("INSERT INTO stock(product_id,warehouse_id,qty) VALUES(%s,%s,%s) ON CONFLICT (product_id, warehouse_id) DO UPDATE SET qty=EXCLUDED.qty",
                        (item['product_id'], count['warehouse_id'], actual))
                db.execute("UPDATE inventory_counts SET status='applied' WHERE id=%s", (cid,))
                db.commit()
                flash('Inventory count applied — stock updated', 'success')
                return redirect(url_for('inventory_counts'))
            db.commit()
            flash('Count saved', 'success')
            return redirect(url_for('edit_inventory_count', cid=cid))
    return render_template('inventory_count_edit.html', count=count, items=items)


@app.route('/inventory/<int:cid>/delete', methods=['POST'])
@superadmin_required
def delete_inventory_count(cid):
    with get_db() as db:
        db.execute("DELETE FROM inventory_count_items WHERE count_id=%s", (cid,))
        db.execute("DELETE FROM inventory_counts WHERE id=%s", (cid,))
        db.commit()
    flash('Inventory count deleted', 'success')
    return redirect(url_for('inventory_counts'))


# ── Warehouses ───────────────────────────────────────────────────────────────

@app.route('/warehouses')
def warehouses():
    with get_db() as db:
        whs = db.execute("SELECT * FROM warehouses").fetchall()
        val_map = {r['warehouse_id']: r['s'] for r in db.execute(
            "SELECT s.warehouse_id, COALESCE(SUM(s.qty*p.cost),0) AS s FROM stock s JOIN products p ON p.id=s.product_id GROUP BY s.warehouse_id").fetchall()}
        count_map = {r['warehouse_id']: r['n'] for r in db.execute(
            "SELECT warehouse_id, COUNT(*) AS n FROM stock WHERE qty>0 GROUP BY warehouse_id").fetchall()}
        result = [{'wh': w, 'value': val_map.get(w['id'], 0), 'product_count': count_map.get(w['id'], 0)} for w in whs]
    return render_template('warehouses.html', warehouses=result)


@app.route('/warehouses/add', methods=['GET', 'POST'])
@admin_required
def add_warehouse():
    if request.method == 'POST':
        with get_db() as db:
            cur = db.execute("INSERT INTO warehouses(name,location) VALUES(%s,%s) RETURNING id", (request.form['name'], request.form.get('location','')))
            wid = cur.fetchone()['id']
            for p in db.execute("SELECT id FROM products").fetchall():
                db.execute("INSERT INTO stock VALUES(%s,%s,0) ON CONFLICT DO NOTHING", (p['id'], wid))
            db.commit()
        flash('Warehouse added', 'success')
        return redirect(url_for('warehouses'))
    return render_template('warehouse_form.html', wh=None)


@app.route('/warehouses/edit/<int:wid>', methods=['GET', 'POST'])
@admin_required
def edit_warehouse(wid):
    with get_db() as db:
        wh = db.execute("SELECT * FROM warehouses WHERE id=%s", (wid,)).fetchone()
        if request.method == 'POST':
            db.execute("UPDATE warehouses SET name=%s,location=%s WHERE id=%s", (request.form['name'], request.form.get('location',''), wid))
            db.commit()
            flash('Warehouse updated', 'success')
            return redirect(url_for('warehouses'))
    return render_template('warehouse_form.html', wh=wh)


# ── Customers ─────────────────────────────────────────────────────────────────

@app.route('/customers')
def customers():
    q = request.args.get('q', '')
    ctype = request.args.get('type', '')
    with get_db() as db:
        base = "SELECT * FROM contacts WHERE 1=1"
        params = []
        if q:
            base += " AND (name ILIKE %s OR company ILIKE %s OR email ILIKE %s OR phone ILIKE %s OR postcode ILIKE %s OR city ILIKE %s OR address ILIKE %s)"
            like = f'%{q}%'
            params += [like, like, like, like, like, like, like]
        if ctype:
            base += " AND type=%s"
            params.append(ctype)
        contacts, outstanding_rows = db.batch(
            (base + " ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))", params),
            """SELECT s.customer_id, s.customer,
                      GREATEST(s.total - COALESCE(ip.paid_sum, 0), 0) AS amt
               FROM sales s
               LEFT JOIN (SELECT sale_id, SUM(amount) AS paid_sum FROM invoice_payments GROUP BY sale_id) ip
                      ON ip.sale_id = s.id
               WHERE s.paid=0 AND s.archived=0 AND s.status='completed'""")
        by_id, by_name = {}, {}
        for r in outstanding_rows:
            if r['customer_id'] is not None:
                by_id[r['customer_id']] = by_id.get(r['customer_id'], 0) + r['amt']
            else:
                by_name[r['customer']] = by_name.get(r['customer'], 0) + r['amt']
        rows = []
        for c in contacts:
            outstanding = by_id.get(c['id'], 0) + by_name.get(c['name'], 0)
            rows.append({'contact': dict(c), 'outstanding': outstanding})
    return render_template('customers.html', customers=rows, q=q, ctype=ctype)


@app.route('/customers/<int:cid>')
def view_customer(cid):
    date_from = request.args.get('date_from', '')
    date_till = request.args.get('date_till', '')
    with get_db() as db:
        c = db.execute("SELECT * FROM contacts WHERE id=%s", (cid,)).fetchone()
        history = db.execute("SELECT * FROM contact_history WHERE contact_id=%s ORDER BY event_date DESC", (cid,)).fetchall()
        cname = c['name']
        sales = db.execute(
            "SELECT * FROM sales WHERE (customer_id=%s OR (customer_id IS NULL AND customer=%s)) AND archived=0 ORDER BY doc_date DESC LIMIT 10",
            (cid, cname)).fetchall()
        purchases = db.execute("SELECT * FROM purchases WHERE supplier_id=%s ORDER BY doc_date DESC LIMIT 10", (cid,)).fetchall()
        outstanding = db.execute(
            """SELECT COALESCE(SUM(GREATEST(s.total - COALESCE(ip.paid_sum, 0), 0)),0) AS s
               FROM sales s
               LEFT JOIN (SELECT sale_id, SUM(amount) AS paid_sum FROM invoice_payments GROUP BY sale_id) ip
                      ON ip.sale_id = s.id
               WHERE (s.customer_id=%s OR (s.customer_id IS NULL AND s.customer=%s))
                 AND s.paid=0 AND s.archived=0 AND s.status='completed'""",
            (cid, cname)
        ).fetchone()['s']

        # Products purchased with optional date filter
        date_params = [cid, cname]
        date_where = ""
        if date_from:
            date_where += " AND s.doc_date >= %s"
            date_params.append(date_from)
        if date_till:
            date_where += " AND s.doc_date <= %s"
            date_params.append(date_till)
        products_bought = db.execute(f"""
            SELECT pr.name as product_name, pr.sku, pr.unit,
                   SUM(si.qty) as total_qty,
                   SUM(si.qty * si.price * (1 - si.discount_pct/100.0)) as total_value
            FROM sale_items si
            JOIN sales s ON s.id = si.sale_id
            JOIN products pr ON pr.id = si.product_id
            WHERE (s.customer_id=%s OR (s.customer_id IS NULL AND s.customer=%s))
              AND s.archived=0 AND s.status='completed'
              {date_where}
            GROUP BY si.product_id, pr.name, pr.sku, pr.unit
            ORDER BY total_qty DESC
        """, date_params).fetchall()

    return render_template('customer_view.html', customer=c, history=history, sales=sales,
                           purchases=purchases, outstanding=outstanding,
                           products_bought=products_bought, date_from=date_from, date_till=date_till)


@app.route('/customers/<int:cid>/statement')
def customer_statement(cid):
    with get_db() as db:
        c = db.execute("SELECT * FROM contacts WHERE id=%s", (cid,)).fetchone()
        if not c:
            flash('Customer not found', 'error')
            return redirect(url_for('customers'))
        cname = c['name']
        invoices = [dict(r) for r in db.execute("""
            SELECT s.id, s.num, s.doc_date, s.total,
                   COALESCE((SELECT SUM(ip.amount) FROM invoice_payments ip WHERE ip.sale_id=s.id), 0) AS paid_amount
            FROM sales s
            WHERE (s.customer_id=%s OR (s.customer_id IS NULL AND s.customer=%s))
              AND s.archived=0 AND s.status='completed'
            ORDER BY s.doc_date, s.id
        """, (cid, cname)).fetchall()]
        payments = [dict(r) for r in db.execute("""
            SELECT ip.payment_date, ip.amount, ip.method, ip.notes, s.num as sale_num
            FROM invoice_payments ip
            JOIN sales s ON s.id = ip.sale_id
            WHERE (s.customer_id=%s OR (s.customer_id IS NULL AND s.customer=%s))
              AND s.archived=0
            ORDER BY ip.payment_date, ip.id
        """, (cid, cname)).fetchall()]
        credits = [dict(r) for r in db.execute("""
            SELECT cn.num, cn.doc_date, cn.total, s.num as sale_num
            FROM credit_notes cn
            LEFT JOIN sales s ON s.id = cn.sale_id
            WHERE (cn.customer_id=%s OR (cn.customer_id IS NULL AND cn.customer=%s))
              AND cn.status != 'draft'
            ORDER BY cn.doc_date, cn.id
        """, (cid, cname)).fetchall()]
    company = get_settings()
    return send_file(io.BytesIO(generate_statement_pdf(dict(c), invoices, company, payments=payments, credits=credits)),
        mimetype='application/pdf', download_name=f"Statement-{c['company'] or c['name']}.pdf", as_attachment=True)


@app.route('/suppliers/<int:cid>/statement')
def supplier_statement(cid):
    """What we owe a supplier: purchases, payments made (Finance expenses linked
    to each purchase) and debit notes, with a running balance."""
    with get_db() as db:
        c = db.execute("SELECT * FROM contacts WHERE id=%s", (cid,)).fetchone()
        if not c:
            flash('Supplier not found', 'error')
            return redirect(url_for('customers', type='supplier'))
        label = c['company'] or c['name']
        purchases, payments, credits = db.batch(
            ("""SELECT p.id, p.num, p.doc_date, p.total::float8 AS total, p.paid,
                       COALESCE((SELECT SUM(t.amount::float8) FROM transactions t
                                 WHERE t.type='expense' AND t.ref_doc=p.num), 0) AS paid_amount
                FROM purchases p
                WHERE p.supplier_id=%s OR (p.supplier_id IS NULL AND p.supplier IN (%s, %s))
                ORDER BY p.doc_date, p.id""", [cid, c['name'], label]),
            ("""SELECT t.doc_date AS payment_date, t.amount::float8 AS amount, t.method, t.ref_doc AS sale_num
                FROM transactions t JOIN purchases p ON p.num = t.ref_doc
                WHERE t.type='expense' AND (p.supplier_id=%s OR (p.supplier_id IS NULL AND p.supplier IN (%s, %s)))
                ORDER BY t.doc_date, t.id""", [cid, c['name'], label]),
            ("""SELECT d.num, d.doc_date, d.total::float8 AS total, p.num AS sale_num
                FROM debit_notes d LEFT JOIN purchases p ON p.id = d.purchase_id
                WHERE d.status <> 'draft' AND (d.supplier_id=%s OR (d.supplier_id IS NULL AND d.supplier IN (%s, %s)))
                ORDER BY d.doc_date, d.id""", [cid, c['name'], label]))
    # purchases ticked "paid" without a recorded payment: show them as settled
    for p in purchases:
        gap = (p['total'] or 0) - (p['paid_amount'] or 0)
        if p['paid'] and gap > 0.005:
            payments.append({'payment_date': p['doc_date'], 'amount': gap, 'method': 'marked paid', 'sale_num': p['num']})
            p['paid_amount'] = p['total']
    company = get_settings()
    pdf = generate_statement_pdf(dict(c), purchases, company, payments=payments, credits=credits, supplier=True)
    return send_file(io.BytesIO(pdf), mimetype='application/pdf',
                     download_name=f"Supplier-Statement-{label}.pdf", as_attachment=True)


@app.route('/customers/<int:cid>/note', methods=['POST'])
@admin_required
def add_customer_note(cid):
    with get_db() as db:
        db.execute('INSERT INTO contact_history(contact_id,event_date,event_type,"desc") VALUES(%s,%s,%s,%s)',
            (cid, date.today().isoformat(), request.form.get('type','note'), request.form['desc']))
        db.commit()
    flash('Note added', 'success')
    return redirect(url_for('view_customer', cid=cid))


@app.route('/customers/add', methods=['GET', 'POST'])
@admin_required
def add_customer():
    if request.method == 'POST':
        with get_db() as db:
            new_cid = db.execute("INSERT INTO contacts(name,type,company,vat_number,phone,email,address,address2,city,postcode,country,balance,discount_pct,currency,notes) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                (request.form['name'], request.form['type'], request.form.get('company',''),
                 request.form.get('vat_number',''), request.form.get('phone',''),
                 request.form.get('email',''), request.form.get('address',''),
                 request.form.get('address2',''), request.form.get('city',''),
                 request.form.get('postcode',''), request.form.get('country',''),
                 float(request.form.get('balance',0)), float(request.form.get('discount_pct',0)),
                 request.form.get('currency','GBP'), request.form.get('notes',''))).fetchone()['id']
            _t = (request.form.get('payment_terms') or '').strip()
            db.execute("UPDATE contacts SET payment_terms=%s WHERE id=%s",
                       (int(float(_t)) if _t.replace('.', '', 1).isdigit() else None, new_cid))
            db.commit()
        ctype = request.form.get('type', 'customer')
        if ctype == 'supplier':
            flash('Supplier added', 'success')
            return redirect(url_for('customers', type='supplier'))
        flash('Customer added', 'success')
        return redirect(url_for('customers'))
    return render_template('customer_form.html', customer=None)


@app.route('/customers/edit/<int:cid>', methods=['GET', 'POST'])
@admin_required
def edit_customer(cid):
    with get_db() as db:
        c = db.execute("SELECT * FROM contacts WHERE id=%s", (cid,)).fetchone()
        if request.method == 'POST':
            new_name = request.form['name']
            new_company = request.form.get('company', '')
            old_name = c['name']
            old_company = c['company'] or ''
            old_label = old_company if old_company else old_name
            new_label = new_company if new_company else new_name
            db.execute("UPDATE contacts SET name=%s,type=%s,company=%s,vat_number=%s,phone=%s,email=%s,address=%s,address2=%s,city=%s,postcode=%s,country=%s,balance=%s,discount_pct=%s,currency=%s,notes=%s WHERE id=%s",
                (new_name, request.form['type'], new_company,
                 request.form.get('vat_number',''), request.form.get('phone',''),
                 request.form.get('email',''), request.form.get('address',''),
                 request.form.get('address2',''), request.form.get('city',''),
                 request.form.get('postcode',''), request.form.get('country',''),
                 float(request.form.get('balance',0)), float(request.form.get('discount_pct',0)),
                 request.form.get('currency','GBP'), request.form.get('notes',''), cid))
            _t = (request.form.get('payment_terms') or '').strip()
            db.execute("UPDATE contacts SET payment_terms=%s WHERE id=%s",
                       (int(float(_t)) if _t.replace('.', '', 1).isdigit() else None, cid))
            if new_label != old_label:
                db.execute("UPDATE sales SET customer=%s WHERE customer_id=%s OR (customer_id IS NULL AND customer=%s)", (new_label, cid, old_label))
                db.execute("UPDATE quotes SET customer=%s WHERE customer_id=%s OR (customer_id IS NULL AND customer=%s)", (new_label, cid, old_label))
            db.commit()
            ctype = request.form.get('type', 'customer')
            if ctype == 'supplier':
                flash('Supplier updated', 'success')
                return redirect(url_for('customers', type='supplier'))
            flash('Customer updated', 'success')
            return redirect(url_for('customers'))
    return render_template('customer_form.html', customer=c)


@app.route('/customers/delete/<int:cid>', methods=['POST'])
@superadmin_required
def delete_customer(cid):
    with get_db() as db:
        row = db.execute("SELECT type FROM contacts WHERE id=%s", (cid,)).fetchone()
        ctype = row['type'] if row else 'customer'
        try:
            db.execute("DELETE FROM contacts WHERE id=%s", (cid,))
            db.commit()
        except psycopg2.IntegrityError:
            db.rollback()
            label = 'Supplier' if ctype == 'supplier' else 'Customer'
            flash(f'{label} cannot be deleted — they have sales, purchases, quotes or credit notes on record.', 'error')
            return redirect(url_for('view_customer', cid=cid))
    if ctype == 'supplier':
        flash('Supplier deleted', 'success')
        return redirect(url_for('customers', type='supplier'))
    flash('Customer deleted', 'success')
    return redirect(url_for('customers'))


# ── Purchases ────────────────────────────────────────────────────────────────

@app.route('/purchases')
def purchases():
    with get_db() as db:
        rows = db.execute("SELECT p.*, w.name as wh_name FROM purchases p LEFT JOIN warehouses w ON w.id=p.warehouse_id ORDER BY doc_date DESC").fetchall()
    return render_template('purchases.html', purchases=rows)


@app.route('/purchases/bulk', methods=['POST'])
@admin_required
def bulk_purchases():
    ids = request.form.getlist('ids[]')
    action = request.form.get('action')
    if not ids:
        return redirect(url_for('purchases'))
    count = 0
    with get_db() as db:
        for pid in ids:
            if action == 'delete':
                db.execute("DELETE FROM purchases WHERE id=%s", (pid,))
                count += 1
        db.commit()
    flash(f'{count} purchase(s) deleted', 'success')
    return redirect(url_for('purchases'))


@app.route('/purchases/from-invoice', methods=['GET', 'POST'])
@admin_required
def import_purchase_invoice():
    import base64
    from difflib import SequenceMatcher

    with get_db() as db:
        suppliers  = [dict(r) for r in db.execute("SELECT * FROM contacts WHERE type='supplier' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()]
        warehouses = [dict(r) for r in db.execute("SELECT * FROM warehouses").fetchall()]
        products   = [dict(r) for r in db.execute("SELECT id, name, sku, barcode, cost, unit FROM products ORDER BY name").fetchall()]

    if request.method == 'GET':
        return render_template('invoice_import.html', suppliers=suppliers, warehouses=warehouses,
                               products=products, extracted=None, today=date.today().isoformat())

    # POST — extract from uploaded invoice
    api_key = os.environ.get('ANTHROPIC_API_KEY')
    if not api_key:
        flash('ANTHROPIC_API_KEY is not set on the server. Add it as an environment variable to enable invoice import.', 'error')
        return redirect(url_for('import_purchase_invoice'))

    f = request.files.get('invoice_file')
    if not f or not f.filename:
        flash('Please select an invoice file to upload', 'error')
        return redirect(url_for('import_purchase_invoice'))

    ext = f.filename.rsplit('.', 1)[-1].lower() if '.' in f.filename else ''
    raw = f.read()
    b64 = base64.b64encode(raw).decode('ascii')
    if ext == 'pdf':
        media_type = 'application/pdf'
        content_block = {'type': 'document', 'source': {'type': 'base64', 'media_type': media_type, 'data': b64}}
    elif ext in ('png', 'jpg', 'jpeg', 'webp', 'gif'):
        media_type = f'image/{"jpeg" if ext=="jpg" else ext}'
        content_block = {'type': 'image', 'source': {'type': 'base64', 'media_type': media_type, 'data': b64}}
    else:
        flash('Unsupported file type. Upload a PDF or image.', 'error')
        return redirect(url_for('import_purchase_invoice'))

    prompt = (
        "Extract line items from this supplier invoice. Return ONLY valid JSON, no prose, no code fences.\n"
        "Shape:\n"
        "{\n"
        '  "supplier": "supplier name if visible, else empty string",\n'
        '  "invoice_date": "YYYY-MM-DD if visible, else empty string",\n'
        '  "currency": "GBP|USD|EUR|CNY|... if visible, else GBP",\n'
        '  "items": [\n'
        '    {"description": "...", "sku": "product code if visible else empty", "qty": number, "unit_price": number}\n'
        "  ]\n"
        "}\n"
        "Only include real product line items — skip totals, tax, shipping lines."
    )

    try:
        from anthropic import Anthropic
        client = Anthropic(api_key=api_key)
        msg = client.messages.create(
            model=os.environ.get('ANTHROPIC_MODEL', 'claude-sonnet-4-5'),
            max_tokens=4096,
            messages=[{'role': 'user', 'content': [content_block, {'type': 'text', 'text': prompt}]}],
        )
        text = msg.content[0].text.strip()
        # Strip code fences if the model added any
        if text.startswith('```'):
            text = text.split('```', 2)[1]
            if text.startswith('json'):
                text = text[4:]
            text = text.strip('` \n')
        data = json.loads(text)
    except Exception as e:
        flash(f'Could not extract invoice: {e}', 'error')
        return redirect(url_for('import_purchase_invoice'))

    def best_match(desc, sku):
        desc_l = (desc or '').lower().strip()
        sku_l  = (sku or '').lower().strip()
        if sku_l:
            for p in products:
                if (p['sku'] or '').lower().strip() == sku_l:
                    return p['id'], 1.0
                if (p['barcode'] or '').lower().strip() == sku_l:
                    return p['id'], 1.0
        best = (None, 0.0)
        for p in products:
            score = SequenceMatcher(None, desc_l, (p['name'] or '').lower()).ratio()
            if score > best[1]:
                best = (p['id'], score)
        return best if best[1] >= 0.55 else (None, best[1])

    extracted_items = []
    for it in data.get('items', []):
        pid, score = best_match(it.get('description', ''), it.get('sku', ''))
        extracted_items.append({
            'description': it.get('description', ''),
            'sku_from_invoice': it.get('sku', ''),
            'qty': float(it.get('qty') or 0),
            'unit_price': float(it.get('unit_price') or 0),
            'matched_product_id': pid,
            'match_score': round(score, 2),
        })

    extracted = {
        'supplier': data.get('supplier', ''),
        'invoice_date': data.get('invoice_date', '') or date.today().isoformat(),
        'currency': data.get('currency', 'GBP') or 'GBP',
        'items': extracted_items,
    }
    return render_template('invoice_import.html', suppliers=suppliers, warehouses=warehouses,
                           products=products, extracted=extracted, today=date.today().isoformat())


@app.route('/purchases/add', methods=['GET', 'POST'])
@admin_required
def add_purchase():
    with get_db() as db:
        suppliers  = [dict(r) for r in db.execute("SELECT * FROM contacts WHERE type='supplier' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()]
        warehouses = [dict(r) for r in db.execute("SELECT * FROM warehouses").fetchall()]
        products   = [dict(r) for r in db.execute("SELECT p.*, COALESCE((SELECT SUM(qty) FROM stock WHERE product_id=p.id), 0) as stock_total FROM products p ORDER BY p.name").fetchall()]
        if request.method == 'POST':
            pids    = request.form.getlist('product_id[]')
            qtys    = request.form.getlist('qty[]')
            prices  = request.form.getlist('price[]')
            tax_pct = float(request.form.get('tax_pct', 0))
            discount= float(request.form.get('global_discount', 0))
            line_total = sum(float(q)*float(p) for q,p in zip(qtys,prices) if q and p)
            disc_amt   = line_total * discount / 100
            subtotal   = line_total - disc_amt
            tax_amount = subtotal * tax_pct / 100
            total      = subtotal + tax_amount
            num         = next_num('PUR', 'purchases')
            wid         = int(request.form['warehouse_id'])
            supplier_id = request.form.get('supplier_id') or None
            cur = db.execute(
                "INSERT INTO purchases(num,doc_date,supplier,supplier_id,warehouse_id,subtotal,total,tax_pct,tax_amount,discount,currency,status,notes) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                (num, request.form['doc_date'], request.form['supplier'], supplier_id, wid,
                 subtotal, total, tax_pct, tax_amount, discount,
                 request.form.get('currency','GBP'), 'received', request.form.get('notes','')))
            purchase_id = cur.fetchone()['id']
            for pid, qty, price in zip(pids, qtys, prices):
                if pid and float(qty or 0) > 0:
                    db.execute("INSERT INTO purchase_items(purchase_id,product_id,qty,price) VALUES(%s,%s,%s,%s)",
                               (purchase_id, int(pid), float(qty), float(price)))
                    db.execute("INSERT INTO stock(product_id,warehouse_id,qty) VALUES(%s,%s,%s) ON CONFLICT(product_id,warehouse_id) DO UPDATE SET qty=stock.qty+excluded.qty",
                               (int(pid), wid, float(qty)))
            if supplier_id:
                db.execute('INSERT INTO contact_history(contact_id,event_date,event_type,"desc") VALUES(%s,%s,\'purchase\',%s)',
                           (supplier_id, request.form['doc_date'], f'Purchase {num} — £{total:,.2f}'))
            db.commit()
            flash(f'Purchase {num} created', 'success')
            return redirect(url_for('purchases'))
    return render_template('purchase_form.html', purchase=None, suppliers=suppliers,
                           warehouses=warehouses, products=products, items=[],
                           today=date.today().isoformat())


@app.route('/purchases/<int:pid>/edit', methods=['GET', 'POST'])
@admin_required
def edit_purchase(pid):
    with get_db() as db:
        purchase   = dict(db.execute("SELECT * FROM purchases WHERE id=%s", (pid,)).fetchone())
        suppliers  = [dict(r) for r in db.execute("SELECT * FROM contacts WHERE type='supplier' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()]
        warehouses = [dict(r) for r in db.execute("SELECT * FROM warehouses").fetchall()]
        products   = [dict(r) for r in db.execute("SELECT p.*, COALESCE((SELECT SUM(qty) FROM stock WHERE product_id=p.id), 0) as stock_total FROM products p ORDER BY p.name").fetchall()]
        items      = [dict(r) for r in db.execute("SELECT * FROM purchase_items WHERE purchase_id=%s", (pid,)).fetchall()]
        if request.method == 'POST':
            pids     = request.form.getlist('product_id[]')
            qtys     = request.form.getlist('qty[]')
            prices   = request.form.getlist('price[]')
            tax_pct  = float(request.form.get('tax_pct', 0))
            discount = float(request.form.get('global_discount', 0))
            line_total = sum(float(q)*float(p) for q,p in zip(qtys,prices) if q and p)
            disc_amt   = line_total * discount / 100
            subtotal   = line_total - disc_amt
            tax_amount = subtotal * tax_pct / 100
            total      = subtotal + tax_amount
            wid        = int(request.form['warehouse_id'])
            supplier_id= request.form.get('supplier_id') or None
            # Reverse old stock
            old_items = db.execute("SELECT * FROM purchase_items WHERE purchase_id=%s", (pid,)).fetchall()
            old_wid   = purchase['warehouse_id']
            for oi in old_items:
                db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s",
                           (oi['qty'], oi['product_id'], old_wid))
            db.execute("DELETE FROM purchase_items WHERE purchase_id=%s", (pid,))
            db.execute("""UPDATE purchases SET doc_date=%s,supplier=%s,supplier_id=%s,warehouse_id=%s,
                          subtotal=%s,total=%s,tax_pct=%s,tax_amount=%s,discount=%s,currency=%s,notes=%s
                          WHERE id=%s""",
                       (request.form['doc_date'], request.form['supplier'], supplier_id, wid,
                        subtotal, total, tax_pct, tax_amount, discount,
                        request.form.get('currency','GBP'), request.form.get('notes',''), pid))
            for p_id, qty, price in zip(pids, qtys, prices):
                if p_id and float(qty or 0) > 0:
                    db.execute("INSERT INTO purchase_items(purchase_id,product_id,qty,price) VALUES(%s,%s,%s,%s)",
                               (pid, int(p_id), float(qty), float(price)))
                    db.execute("INSERT INTO stock(product_id,warehouse_id,qty) VALUES(%s,%s,%s) ON CONFLICT(product_id,warehouse_id) DO UPDATE SET qty=stock.qty+excluded.qty",
                               (int(p_id), wid, float(qty)))
            db.commit()
            flash(f'Purchase {purchase["num"]} updated', 'success')
            return redirect(url_for('view_purchase', pid=pid))
    return render_template('purchase_form.html', purchase=purchase, suppliers=suppliers,
                           warehouses=warehouses, products=products, items=items,
                           today=date.today().isoformat())


@app.route('/purchases/<int:pid>')
def view_purchase(pid):
    with get_db() as db:
        p = db.execute("SELECT pu.*, w.name as wh_name FROM purchases pu LEFT JOIN warehouses w ON w.id=pu.warehouse_id WHERE pu.id=%s", (pid,)).fetchone()
        items = db.execute("SELECT pi.*, pr.name as product_name, pr.unit FROM purchase_items pi JOIN products pr ON pr.id=pi.product_id WHERE pi.purchase_id=%s", (pid,)).fetchall()
        debit_notes_list = db.execute("SELECT * FROM debit_notes WHERE purchase_id=%s ORDER BY doc_date DESC", (pid,)).fetchall()
        bank_entries, linked_entries = [], []
        if p:
            linked_entries = db.execute("""SELECT id, doc_date, "desc", amount, method FROM transactions
                                           WHERE type='expense' AND ref_doc=%s ORDER BY doc_date""", (p['num'],)).fetchall()
            if not p['paid'] and session.get('role') in ('admin', 'editor'):
                bank_entries = db.execute("""SELECT id, doc_date, "desc", amount, method, contact, contact_id FROM transactions
                    WHERE type='expense' AND COALESCE(ref_doc,'')='' AND "desc" NOT LIKE 'Bank reconciliation adjustment%%'
                    ORDER BY (contact_id IS NOT DISTINCT FROM %s) DESC, doc_date DESC LIMIT 30""", (p['supplier_id'],)).fetchall()
    return render_template('purchase_view.html', purchase=p, items=items, debit_notes_list=debit_notes_list,
                           bank_entries=bank_entries, linked_entries=linked_entries)


@app.route('/purchases/<int:pid>/export/pdf')
def export_purchase_pdf(pid):
    with get_db() as db:
        p = dict(db.execute("SELECT pu.*, w.name as wh_name FROM purchases pu LEFT JOIN warehouses w ON w.id=pu.warehouse_id WHERE pu.id=%s", (pid,)).fetchone())
        items = [dict(r) for r in db.execute("SELECT pi.*, pr.name as product_name, pr.unit FROM purchase_items pi JOIN products pr ON pr.id=pi.product_id WHERE pi.purchase_id=%s", (pid,)).fetchall()]
    return send_file(io.BytesIO(generate_pdf(f"Purchase {p['num']}", p, items)), mimetype='application/pdf', download_name=f"{p['num']}.pdf", as_attachment=True)


@app.route('/purchases/<int:pid>/export/excel')
def export_purchase_excel(pid):
    with get_db() as db:
        p = dict(db.execute("SELECT pu.*, w.name as wh_name FROM purchases pu LEFT JOIN warehouses w ON w.id=pu.warehouse_id WHERE pu.id=%s", (pid,)).fetchone())
        items = [dict(r) for r in db.execute("SELECT pi.*, pr.name as product_name, pr.unit, pr.carton_qty FROM purchase_items pi JOIN products pr ON pr.id=pi.product_id WHERE pi.purchase_id=%s", (pid,)).fetchall()]
        supplier = None
        if p.get('supplier_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (p['supplier_id'],)).fetchone()
            if row: supplier = dict(row)
    company = get_settings()
    return send_file(io.BytesIO(generate_excel(p['num'], p, items, doc_type='purchase', contact=supplier, company=company)), mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', download_name=f"{p['num']}.xlsx", as_attachment=True)


# ── Supplier Orders ───────────────────────────────────────────────────────────

@app.route('/supplier-orders')
def supplier_orders():
    with get_db() as db:
        rows = db.execute("""
            SELECT o.*, (SELECT COUNT(*) FROM supplier_order_items WHERE order_id=o.id) AS item_count,
                        (SELECT COALESCE(SUM(cbm*ctns),0) FROM supplier_order_items WHERE order_id=o.id) AS total_cbm,
                        (SELECT COALESCE(SUM(ctns),0) FROM supplier_order_items WHERE order_id=o.id) AS total_ctns
            FROM supplier_orders o ORDER BY doc_date DESC, id DESC
        """).fetchall()
    return render_template('supplier_orders.html', orders=rows)


@app.route('/supplier-orders/add', methods=['GET', 'POST'])
@admin_required
def add_supplier_order():
    with get_db() as db:
        suppliers = [dict(r) for r in db.execute("SELECT * FROM contacts WHERE type='supplier' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()]
        products = [dict(r) for r in db.execute("SELECT id, name, sku, article, barcode, photo, cbm, carton_qty FROM products ORDER BY name").fetchall()]
        if request.method == 'POST':
            num = next_num('SO', 'supplier_orders')
            supplier_id = request.form.get('supplier_id') or None
            cur = db.execute(
                "INSERT INTO supplier_orders(num,doc_date,supplier,supplier_id,notes,status) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",
                (num, request.form['doc_date'], request.form.get('supplier',''),
                 supplier_id, request.form.get('notes',''), 'draft'))
            order_id = cur.fetchone()['id']
            _save_supplier_order_items(db, order_id)
            db.commit()
            flash(f'Order {num} created', 'success')
            return redirect(url_for('view_supplier_order', oid=order_id))
    return render_template('supplier_order_form.html', order=None, items=[],
                           suppliers=suppliers, products=products, today=date.today().isoformat())


@app.route('/supplier-orders/<int:oid>/edit', methods=['GET', 'POST'])
@admin_required
def edit_supplier_order(oid):
    with get_db() as db:
        order = db.execute("SELECT * FROM supplier_orders WHERE id=%s", (oid,)).fetchone()
        if not order:
            flash('Order not found', 'error')
            return redirect(url_for('supplier_orders'))
        order = dict(order)
        suppliers = [dict(r) for r in db.execute("SELECT * FROM contacts WHERE type='supplier' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()]
        products = [dict(r) for r in db.execute("SELECT id, name, sku, article, barcode, photo, cbm, carton_qty FROM products ORDER BY name").fetchall()]
        items = [dict(r) for r in db.execute("SELECT * FROM supplier_order_items WHERE order_id=%s ORDER BY id", (oid,)).fetchall()]
        if request.method == 'POST':
            supplier_id = request.form.get('supplier_id') or None
            db.execute("""UPDATE supplier_orders SET doc_date=%s,supplier=%s,supplier_id=%s,notes=%s WHERE id=%s""",
                       (request.form['doc_date'], request.form.get('supplier',''),
                        supplier_id, request.form.get('notes',''), oid))
            _save_supplier_order_items(db, oid, replace=True)
            db.commit()
            flash(f'Order {order["num"]} updated', 'success')
            return redirect(url_for('view_supplier_order', oid=oid))
    return render_template('supplier_order_form.html', order=order, items=items,
                           suppliers=suppliers, products=products, today=date.today().isoformat())


def _save_supplier_order_items(db, order_id, replace=False):
    old_photos = set()
    if replace:
        old_photos = set(r['photo'] for r in db.execute(
            "SELECT photo FROM supplier_order_items WHERE order_id=%s", (order_id,)).fetchall() if r['photo'])
        db.execute("DELETE FROM supplier_order_items WHERE order_id=%s", (order_id,))

    names    = request.form.getlist('item_name[]')
    articles = request.form.getlist('item_article[]')
    cbms     = request.form.getlist('item_cbm[]')
    ctnss    = request.form.getlist('item_ctns[]')
    ppcs     = request.form.getlist('item_pcs_per_ctn[]')
    existing = request.form.getlist('existing_photo[]')
    files    = request.files.getlist('item_photo[]')

    used_photos = set()
    for i, name in enumerate(names):
        if not (name or '').strip() and not (articles[i] if i < len(articles) else '').strip():
            continue
        photo = ''
        if i < len(files):
            saved = _save_photo(files[i])
            if saved:
                photo = saved
        if not photo and i < len(existing):
            photo = existing[i]
        if photo:
            used_photos.add(photo)
        db.execute(
            "INSERT INTO supplier_order_items(order_id,name,article,photo,cbm,ctns,pcs_per_ctn) VALUES(%s,%s,%s,%s,%s,%s,%s)",
            (order_id, name, articles[i] if i < len(articles) else '', photo,
             float(cbms[i] or 0) if i < len(cbms) else 0,
             float(ctnss[i] or 0) if i < len(ctnss) else 0,
             float(ppcs[i] or 0) if i < len(ppcs) else 0))

    if replace:
        for stale in old_photos - used_photos:
            try:
                os.remove(os.path.join(UPLOAD_FOLDER, stale))
            except OSError:
                pass


@app.route('/supplier-orders/<int:oid>')
def view_supplier_order(oid):
    with get_db() as db:
        order = db.execute("SELECT * FROM supplier_orders WHERE id=%s", (oid,)).fetchone()
        if not order:
            flash('Order not found', 'error')
            return redirect(url_for('supplier_orders'))
        items = [dict(r) for r in db.execute("SELECT * FROM supplier_order_items WHERE order_id=%s ORDER BY id", (oid,)).fetchall()]
    return render_template('supplier_order_view.html', order=dict(order), items=items)


@app.route('/supplier-orders/<int:oid>/export/excel')
def export_supplier_order_excel(oid):
    import openpyxl
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from openpyxl.utils import get_column_letter
    from openpyxl.drawing.image import Image as XLImage
    from PIL import Image as PILImage

    with get_db() as db:
        order = db.execute("SELECT * FROM supplier_orders WHERE id=%s", (oid,)).fetchone()
        if not order:
            flash('Order not found', 'error')
            return redirect(url_for('supplier_orders'))
        order = dict(order)
        items = [dict(r) for r in db.execute("SELECT * FROM supplier_order_items WHERE order_id=%s ORDER BY id", (oid,)).fetchall()]

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = order['num'][:31]

    thin = Side(style='thin', color='D0D7DE')
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    header_fill = PatternFill('solid', fgColor='1F2937')
    title_font = Font(bold=True, size=16, color='0F172A')
    meta_font = Font(size=11, color='475569')
    head_font = Font(bold=True, size=11, color='FFFFFF')

    ws['A1'] = f"Supplier Order  {order['num']}"
    ws['A1'].font = title_font
    ws.merge_cells('A1:H1')
    ws['A2'] = f"Date: {fmt_dmy(order['doc_date'])}   |   Supplier: {order['supplier'] or '—'}"
    ws['A2'].font = meta_font
    ws.merge_cells('A2:H2')
    if order.get('notes'):
        ws['A3'] = f"Notes: {order['notes']}"
        ws['A3'].font = meta_font
        ws.merge_cells('A3:H3')
        header_row = 5
    else:
        header_row = 4

    headers = ['#', 'Photo', 'Name', 'Article', 'CBM', 'CTNS', 'Pcs/CTN', 'Total CBM']
    for i, h in enumerate(headers, start=1):
        c = ws.cell(row=header_row, column=i, value=h)
        c.font = head_font
        c.fill = header_fill
        c.alignment = Alignment(horizontal='center', vertical='center')
        c.border = border
    ws.row_dimensions[header_row].height = 22

    widths = [5, 14, 32, 14, 10, 10, 10, 12]
    for i, w in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(i)].width = w

    total_ctns = 0.0
    total_cbm = 0.0
    row = header_row + 1
    for idx, it in enumerate(items, start=1):
        ws.row_dimensions[row].height = 60
        ws.cell(row=row, column=1, value=idx).alignment = Alignment(horizontal='center', vertical='center')

        photo_path = os.path.join(UPLOAD_FOLDER, it['photo']) if it.get('photo') else None
        if photo_path and os.path.exists(photo_path):
            try:
                with PILImage.open(photo_path) as pim:
                    pim.thumbnail((96, 96), PILImage.LANCZOS)
                    tmp_buf = io.BytesIO()
                    pim.convert('RGB').save(tmp_buf, format='PNG')
                    tmp_buf.seek(0)
                xlimg = XLImage(tmp_buf)
                xlimg.width = 72
                xlimg.height = 72
                ws.add_image(xlimg, f'B{row}')
            except Exception:
                pass

        ctns = float(it.get('ctns') or 0)
        cbm  = float(it.get('cbm') or 0)
        ppc  = float(it.get('pcs_per_ctn') or 0)
        line_cbm = ctns * cbm
        total_ctns += ctns
        total_cbm  += line_cbm

        values = [it.get('name', ''), it.get('article', ''), cbm, ctns, ppc, line_cbm]
        for ci, v in enumerate(values, start=3):
            c = ws.cell(row=row, column=ci, value=v)
            c.alignment = Alignment(vertical='center', horizontal='left' if ci in (3, 4) else 'right', wrap_text=True)
            c.border = border
            if ci == 5 or ci == 8:
                c.number_format = '0.000'
            elif ci in (6, 7):
                c.number_format = '0'
        ws.cell(row=row, column=1).border = border
        ws.cell(row=row, column=2).border = border
        row += 1

    # Totals row
    tot_font = Font(bold=True, size=11)
    tot_fill = PatternFill('solid', fgColor='F1F5F9')
    ws.cell(row=row, column=1, value='Totals').font = tot_font
    ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=5)
    for col in range(1, 9):
        cc = ws.cell(row=row, column=col)
        cc.fill = tot_fill
        cc.border = border
        cc.font = tot_font
    ws.cell(row=row, column=6, value=total_ctns).number_format = '0'
    ws.cell(row=row, column=8, value=total_cbm).number_format = '0.000'
    ws.cell(row=row, column=1).alignment = Alignment(horizontal='right', vertical='center')
    for col in (6, 8):
        ws.cell(row=row, column=col).alignment = Alignment(horizontal='right', vertical='center')

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return send_file(buf, mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                     download_name=f"{order['num']}.xlsx", as_attachment=True)


@app.route('/supplier-orders/<int:oid>/delete', methods=['POST'])
@superadmin_required
def delete_supplier_order(oid):
    with get_db() as db:
        photos = db.execute("SELECT photo FROM supplier_order_items WHERE order_id=%s", (oid,)).fetchall()
        for p in photos:
            if p['photo']:
                try:
                    os.remove(os.path.join(UPLOAD_FOLDER, p['photo']))
                except OSError:
                    pass
        db.execute("DELETE FROM supplier_orders WHERE id=%s", (oid,))
        db.commit()
    flash('Order deleted', 'success')
    return redirect(url_for('supplier_orders'))


# ── Sales ─────────────────────────────────────────────────────────────────────

@app.route('/sales')
def sales():
    date_from = request.args.get('date_from', '')
    date_till = request.args.get('date_till', '')
    customer_id = request.args.get('customer_id', '')
    status_filter = request.args.get('status', '')
    q = request.args.get('q', '').strip()
    pay = request.args.get('pay', '')
    today_s = date.today().isoformat()
    with get_db() as db:
        params = []
        where = "WHERE s.archived=0"
        if pay == 'paid':
            where += " AND s.paid=1"
        elif pay in ('unpaid', 'overdue'):
            where += " AND s.paid=0 AND s.status='completed'"
            if pay == 'overdue':
                where += " AND COALESCE(s.due_date,'')<>'' AND s.due_date < %s"
                params.append(today_s)
        if date_from:
            where += " AND s.doc_date >= %s"
            params.append(date_from)
        if date_till:
            where += " AND s.doc_date <= %s"
            params.append(date_till)
        if customer_id:
            where += " AND s.customer_id = %s"
            params.append(customer_id)
        if status_filter:
            where += " AND s.status = %s"
            params.append(status_filter)
        if q:
            where += (" AND (s.num ILIKE %s OR s.customer ILIKE %s OR c.company ILIKE %s OR c.name ILIKE %s"
                      " OR EXISTS (SELECT 1 FROM sale_items si JOIN products p ON p.id=si.product_id"
                      " WHERE si.sale_id=s.id AND (p.name ILIKE %s OR p.article ILIKE %s OR p.sku ILIKE %s)))")
            params += [f'%{q}%'] * 7
        rows, customers = db.batch(
            (f"""SELECT s.*, COALESCE(NULLIF(c.company,''), NULLIF(s.customer,''), c.name) as customer,
                       COALESCE(ip.paid_sum, 0) AS paid_amount,
                       CONCAT_WS(' ', s.customer, c.name, c.company, c.email, c.phone, it.words) AS search_extra
                FROM sales s
                LEFT JOIN contacts c ON c.id=s.customer_id
                LEFT JOIN (SELECT sale_id, SUM(amount) AS paid_sum FROM invoice_payments GROUP BY sale_id) ip
                       ON ip.sale_id = s.id
                LEFT JOIN (SELECT si.sale_id,
                                  STRING_AGG(CONCAT_WS(' ', p.name, p.article, p.sku), ' ') AS words
                           FROM sale_items si JOIN products p ON p.id=si.product_id
                           GROUP BY si.sale_id) it ON it.sale_id = s.id
                {where} ORDER BY s.doc_date DESC""", params),
            "SELECT id, COALESCE(NULLIF(company,''), name) as label FROM contacts WHERE type='customer' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))")
        # Real outstanding per invoice: 0 if flagged paid, else total - payments received (floored at 0)
        for r in rows:
            if r.get('paid'):
                r['outstanding'] = 0
            else:
                r['outstanding'] = max(0, (r['total'] or 0) - (r['paid_amount'] or 0))
            r['days_overdue'] = 0
            if not r.get('paid') and r.get('status') == 'completed' and r['outstanding'] >= 0.01 and r.get('due_date'):
                try:
                    r['days_overdue'] = max(0, (date.today() - date.fromisoformat(r['due_date'])).days)
                except ValueError:
                    pass
        if pay == 'overdue':
            rows = [r for r in rows if r['outstanding'] >= 0.01]
    return render_template('sales.html', sales=rows, date_from=date_from, date_till=date_till,
                           customer_id=customer_id, customers=customers, status_filter=status_filter, q=q, pay=pay)


@app.route('/sales/archive')
def sales_archive():
    with get_db() as db:
        rows = [dict(r) for r in db.execute("""
            SELECT s.*, COALESCE(NULLIF(c.company,''), NULLIF(s.customer,''), c.name) as customer
            FROM sales s LEFT JOIN contacts c ON c.id=s.customer_id
            WHERE s.archived=1 ORDER BY s.doc_date DESC
        """).fetchall()]
    return render_template('sales_archive.html', sales=rows)


@app.route('/sales/add', methods=['GET', 'POST'])
@admin_required
def add_sale():
    with get_db() as db:
        customers, warehouses, products, discounts = db.batch(
            "SELECT * FROM contacts WHERE type='customer' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))",
            "SELECT * FROM warehouses",
            """SELECT p.*, COALESCE(st.qty, 0) AS stock_total FROM products p
               LEFT JOIN (SELECT product_id, SUM(qty) AS qty FROM stock GROUP BY product_id) st
                      ON st.product_id = p.id
               ORDER BY p.name""",
            "SELECT * FROM discounts WHERE active=1")
        if request.method == 'POST':
            pids = request.form.getlist('product_id[]')
            wids = request.form.getlist('warehouse_id[]')
            qtys = request.form.getlist('qty[]')
            prices = request.form.getlist('price[]')
            disc_pcts = request.form.getlist('discount_pct[]')
            global_disc = float(request.form.get('global_discount', 0))
            tax_pct = float(request.form.get('tax_pct', 0))
            delivery_charge = float(request.form.get('delivery_charge') or 0)
            delivery_method = request.form.get('delivery_method', '')
            subtotal = sum(float(q)*float(p)*(1-float(d)/100) for q,p,d in zip(qtys,prices,disc_pcts) if q and p) * (1 - global_disc/100)
            # VAT is charged on goods + delivery (standard UK treatment)
            tax_amount = (subtotal + delivery_charge) * tax_pct / 100
            total = subtotal + delivery_charge + tax_amount
            num = next_num('INV', 'sales')
            customer_id = request.form.get('customer_id') or None
            cur = db.execute("INSERT INTO sales(num,doc_date,customer,customer_id,subtotal,total,discount,tax_pct,tax_amount,delivery_charge,delivery_method,currency,status,notes) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                (num, request.form['doc_date'], request.form['customer'], customer_id, subtotal, total, global_disc, tax_pct, tax_amount,
                 delivery_charge, delivery_method,
                 request.form.get('currency','GBP'), 'completed', request.form.get('notes','')))
            sale_id = cur.fetchone()['id']
            db.execute("UPDATE sales SET due_date=%s WHERE id=%s", (_form_due_date(db, request.form, customer_id), sale_id))
            cost_by_id = {p['id']: p.get('cost') or 0 for p in products}
            for pid, wid, qty, price, disc in zip(pids, wids, qtys, prices, disc_pcts):
                if pid and float(qty) > 0:
                    db.execute("INSERT INTO sale_items(sale_id,product_id,warehouse_id,qty,price,discount_pct,cost) VALUES(%s,%s,%s,%s,%s,%s,%s)",
                        (sale_id, int(pid), int(wid), float(qty), float(price), float(disc), cost_by_id.get(int(pid), 0)))
                    db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s", (float(qty), int(pid), int(wid)))
            if customer_id:
                db.execute('INSERT INTO contact_history(contact_id,event_date,event_type,"desc") VALUES(%s,%s,\'sale\',%s)',
                    (customer_id, request.form['doc_date'], f'Sale {num} — £{total:,.2f}'))
            db.commit()
            flash(f'Sale {num} created', 'success')
            return redirect(url_for('sales'))
    return render_template('sale_form.html', customers=customers, warehouses=warehouses, products=products, discounts=discounts, today=date.today().isoformat(),
                           terms_choices=TERMS_CHOICES, default_terms=_default_terms())


# ── POS (quick checkout) ────────────────────────────────────────────────────

@app.route('/pos')
@admin_required
def pos():
    with get_db() as db:
        products, customers = db.batch(
            """SELECT p.*, COALESCE(st.qty, 0) AS stock_qty
               FROM products p
               LEFT JOIN (SELECT product_id, SUM(qty) AS qty FROM stock GROUP BY product_id) st
                      ON st.product_id = p.id
               ORDER BY p.name""",
            "SELECT id, name, company, phone FROM contacts WHERE type='customer' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))")
    return render_template('pos.html', products=products, customers=customers)


@app.route('/pos/checkout', methods=['POST'])
@admin_required
def pos_checkout():
    pids = request.form.getlist('product_id[]')
    qtys = request.form.getlist('qty[]')
    prices = request.form.getlist('price[]')
    if not pids:
        flash('Cart is empty', 'error')
        return redirect(url_for('pos'))

    with get_db() as db:
        wh_id = request.form.get('warehouse_id', type=int)
        if not wh_id:
            wh_row = db.execute("SELECT id FROM warehouses ORDER BY id LIMIT 1").fetchone()
            if not wh_row:
                flash('No warehouse configured', 'error')
                return redirect(url_for('pos'))
            wh_id = wh_row['id']

        # Stock availability check — POS sales must not oversell.
        insufficient = []
        for pid, qty in zip(pids, qtys):
            qty = float(qty)
            avail = db.execute("SELECT COALESCE(SUM(qty),0) AS q FROM stock WHERE product_id=%s AND warehouse_id=%s",
                                (int(pid), wh_id)).fetchone()['q']
            if qty > avail:
                p = db.execute("SELECT name FROM products WHERE id=%s", (int(pid),)).fetchone()
                insufficient.append(f"{p['name'] if p else pid} (have {avail:g}, need {qty:g})")
        if insufficient:
            flash('Not enough stock: ' + '; '.join(insufficient), 'error')
            return redirect(url_for('pos'))

        subtotal = sum(float(q) * float(pr) for q, pr in zip(qtys, prices))
        tax_pct = float(request.form.get('tax_pct') or 0)
        tax_amount = subtotal * tax_pct / 100
        total = subtotal + tax_amount
        currency = request.form.get('currency', 'GBP')
        customer_id = request.form.get('customer_id') or None
        customer = request.form.get('customer') or 'Walk-in customer'
        now = datetime.now().strftime('%Y-%m-%d')
        num = next_num('INV', 'sales')

        cur = db.execute(
            "INSERT INTO sales(num,doc_date,customer,customer_id,subtotal,total,discount,tax_pct,tax_amount,currency,status,notes) "
            "VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
            (num, now, customer, customer_id, subtotal, total, 0, tax_pct, tax_amount, currency, 'completed', 'POS sale'))
        sale_id = cur.fetchone()['id']

        cost_by_id = {r['id']: r['cost'] or 0 for r in db.execute(
            "SELECT id, cost FROM products WHERE id = ANY(%s)", ([int(pid) for pid in pids],)).fetchall()}
        for pid, qty, price in zip(pids, qtys, prices):
            db.execute("INSERT INTO sale_items(sale_id,product_id,warehouse_id,qty,price,discount_pct,cost) VALUES(%s,%s,%s,%s,%s,%s,%s)",
                       (sale_id, int(pid), wh_id, float(qty), float(price), 0, cost_by_id.get(int(pid), 0)))
            db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s", (float(qty), int(pid), wh_id))

        cash_amount = float(request.form.get('cash_amount') or 0)
        card_amount = float(request.form.get('card_amount') or 0)
        for method, amt in (('cash', cash_amount), ('card', card_amount)):
            if amt > 0:
                tid = db.execute(
                    'INSERT INTO transactions(doc_date,type,method,"desc",amount,currency,contact_id,contact,ref_doc) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id',
                    (now, 'income', method, f'POS sale {num}', amt, currency, customer_id, customer, num)).fetchone()['id']
                db.execute(
                    "INSERT INTO invoice_payments(sale_id,payment_date,amount,method,notes,created_at,transaction_id,linked) VALUES(%s,%s,%s,%s,%s,%s,%s,0)",
                    (sale_id, now, amt, method, 'POS sale', datetime.utcnow().isoformat(), tid))
        paid_total = cash_amount + card_amount
        db.execute("UPDATE sales SET paid=%s WHERE id=%s", (1 if paid_total >= total - 0.01 else 0, sale_id))

        if customer_id:
            db.execute('INSERT INTO contact_history(contact_id,event_date,event_type,"desc") VALUES(%s,%s,\'sale\',%s)',
                       (customer_id, now, f'POS Sale {num} — £{total:,.2f}'))
        db.commit()

    tendered = float(request.form.get('amount_tendered') or 0)
    change = max(0, tendered - total) if cash_amount > 0 and card_amount == 0 else 0
    return redirect(url_for('pos_receipt', sid=sale_id, tendered=f'{tendered:.2f}', change=f'{change:.2f}'))


@app.route('/pos/receipt/<int:sid>')
@admin_required
def pos_receipt(sid):
    with get_db() as db:
        sale = db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone()
        if not sale:
            flash('Sale not found', 'error')
            return redirect(url_for('pos'))
        items = db.execute("""
            SELECT si.*, p.name AS product_name, p.unit
            FROM sale_items si JOIN products p ON p.id = si.product_id
            WHERE si.sale_id=%s
        """, (sid,)).fetchall()
        payments = db.execute("SELECT * FROM invoice_payments WHERE sale_id=%s", (sid,)).fetchall()
        co = get_settings()
    tendered = request.args.get('tendered', type=float) or 0
    change = request.args.get('change', type=float) or 0
    return render_template('pos_receipt.html', sale=sale, items=items, payments=payments, co=co,
                            tendered=tendered, change=change)


@app.route('/customers/<int:cid>/last-prices')
@admin_required
def customer_last_prices(cid):
    """For the sale form: the price this customer was last charged for each
    product (from their most recent completed invoice containing it)."""
    with get_db() as db:
        rows = db.execute("""
            SELECT DISTINCT ON (si.product_id) si.product_id, si.price
            FROM sale_items si JOIN sales s ON s.id = si.sale_id
            WHERE s.customer_id = %s AND s.status = 'completed' AND s.archived = 0
            ORDER BY si.product_id, s.doc_date DESC, s.id DESC
        """, (cid,)).fetchall()
    return jsonify({str(r['product_id']): r['price'] for r in rows})


@app.route('/sales/<int:sid>')
def view_sale(sid):
    with get_db() as db:
        s = dict(db.execute("""
            SELECT s.*, COALESCE(NULLIF(c.company,''), NULLIF(s.customer,''), c.name) as customer
            FROM sales s LEFT JOIN contacts c ON c.id=s.customer_id WHERE s.id=%s
        """, (sid,)).fetchone())
        items = db.execute("SELECT si.*, pr.name as product_name, pr.unit, pr.carton_qty, pr.article, w.name as wh_name FROM sale_items si JOIN products pr ON pr.id=si.product_id JOIN warehouses w ON w.id=si.warehouse_id WHERE si.sale_id=%s", (sid,)).fetchall()
        customer = None
        if s.get('customer_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (s['customer_id'],)).fetchone()
            if row:
                customer = dict(row)
        payments = db.execute("SELECT * FROM invoice_payments WHERE sale_id=%s ORDER BY payment_date", (sid,)).fetchall()
        payments_total = sum(p['amount'] for p in payments)
        # If the invoice is flagged fully paid, treat it as paid in full even
        # when it was marked via the Paid toggle (which records no payment row).
        paid_total = s['total'] if s.get('paid') else payments_total
        outstanding = max(0, s['total'] - paid_total)
        credit_notes_list = db.execute("SELECT * FROM credit_notes WHERE sale_id=%s ORDER BY doc_date DESC", (sid,)).fetchall()
        owed_by_payments = round(s['total'] - payments_total, 2)
        s['days_overdue'] = 0
        if not s.get('paid') and s.get('status') == 'completed' and outstanding >= 0.01 and s.get('due_date'):
            try:
                s['days_overdue'] = max(0, (date.today() - date.fromisoformat(s['due_date'])).days)
            except ValueError:
                pass
        bank_entries = (_unlinked_income(db, s.get('customer_id'))
                        if owed_by_payments >= 0.01 and s.get('status') != 'cancelled'
                        and session.get('role') in ('admin', 'editor') else [])
        invoice_token = None
        if customer and customer.get('phone'):
            invoice_token = str(uuid.uuid4())
            db.execute("DELETE FROM invoice_tokens WHERE expires_at < %s", (time.time(),))
            db.execute("INSERT INTO invoice_tokens(token, sale_id, expires_at) VALUES(%s,%s,%s)",
                       (invoice_token, sid, time.time() + 7 * 24 * 3600))
        db.commit()
    company = get_settings()
    return render_template('sale_view.html', sale=s, items=items, customer=customer, company=company,
                           payments=payments, paid_total=paid_total, outstanding=outstanding,
                           credit_notes_list=credit_notes_list, invoice_token=invoice_token,
                           bank_entries=bank_entries, owed_by_payments=owed_by_payments,
                           today=date.today().isoformat())


@app.route('/sales/<int:sid>/edit', methods=['GET', 'POST'])
@admin_required
def edit_sale(sid):
    with get_db() as db:
        sale = db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone()
        if not sale or sale['status'] == 'cancelled':
            flash('Sale cannot be edited', 'error')
            return redirect(url_for('sales'))
        customers = [dict(r) for r in db.execute("SELECT * FROM contacts WHERE type='customer' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()]
        warehouses = [dict(r) for r in db.execute("SELECT * FROM warehouses").fetchall()]
        products = [dict(r) for r in db.execute("SELECT p.*, COALESCE((SELECT SUM(qty) FROM stock WHERE product_id=p.id), 0) as stock_total FROM products p ORDER BY p.name").fetchall()]
        discounts = db.execute("SELECT * FROM discounts WHERE active=1").fetchall()
        items = [dict(r) for r in db.execute("SELECT * FROM sale_items WHERE sale_id=%s", (sid,)).fetchall()]
        if request.method == 'POST':
            pids = request.form.getlist('product_id[]')
            wids = request.form.getlist('warehouse_id[]')
            qtys = request.form.getlist('qty[]')
            prices = request.form.getlist('price[]')
            disc_pcts = request.form.getlist('discount_pct[]')
            # Restore stock from old items before validation
            for item in items:
                db.execute("UPDATE stock SET qty=qty+%s WHERE product_id=%s AND warehouse_id=%s",
                    (item['qty'], item['product_id'], item['warehouse_id']))
            global_disc = float(request.form.get('global_discount', 0))
            tax_pct = float(request.form.get('tax_pct', 0))
            delivery_charge = float(request.form.get('delivery_charge') or 0)
            delivery_method = request.form.get('delivery_method', '')
            subtotal = sum(float(q)*float(p)*(1-float(d)/100) for q,p,d in zip(qtys,prices,disc_pcts) if q and p) * (1 - global_disc/100)
            # VAT is charged on goods + delivery (standard UK treatment)
            tax_amount = (subtotal + delivery_charge) * tax_pct / 100
            total = subtotal + delivery_charge + tax_amount
            customer_id = request.form.get('customer_id') or None
            db.execute("UPDATE sales SET due_date=%s WHERE id=%s",
                       (_form_due_date(db, request.form, request.form.get('customer_id') or None), sid))
            db.execute("UPDATE sales SET doc_date=%s,customer=%s,customer_id=%s,subtotal=%s,total=%s,discount=%s,tax_pct=%s,tax_amount=%s,delivery_charge=%s,delivery_method=%s,currency=%s,notes=%s WHERE id=%s",
                (request.form['doc_date'], request.form['customer'], customer_id, subtotal, total, global_disc, tax_pct, tax_amount,
                 delivery_charge, delivery_method,
                 request.form.get('currency', 'GBP'), request.form.get('notes', ''), sid))
            db.execute("DELETE FROM sale_items WHERE sale_id=%s", (sid,))
            cost_by_id = {p['id']: p.get('cost') or 0 for p in products}
            for pid, wid, qty, price, disc in zip(pids, wids, qtys, prices, disc_pcts):
                if pid and float(qty) > 0:
                    db.execute("INSERT INTO sale_items(sale_id,product_id,warehouse_id,qty,price,discount_pct,cost) VALUES(%s,%s,%s,%s,%s,%s,%s)",
                        (sid, int(pid), int(wid), float(qty), float(price), float(disc), cost_by_id.get(int(pid), 0)))
                    db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s", (float(qty), int(pid), int(wid)))
            db.commit()
            flash(f'Sale {sale["num"]} updated', 'success')
            return redirect(url_for('view_sale', sid=sid))
    return render_template('sale_form.html', sale=dict(sale), items=items,
                           terms_choices=TERMS_CHOICES, default_terms=_default_terms(),
        customers=customers, warehouses=warehouses, products=products, discounts=discounts)


@app.route('/sales/cancel/<int:sid>', methods=['POST'])
@admin_required
def cancel_sale(sid):
    with get_db() as db:
        s = db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone()
        if s['status'] == 'completed':
            for item in db.execute("SELECT * FROM sale_items WHERE sale_id=%s", (sid,)).fetchall():
                db.execute("UPDATE stock SET qty=qty+%s WHERE product_id=%s AND warehouse_id=%s", (item['qty'], item['product_id'], item['warehouse_id']))
        db.execute("UPDATE sales SET status='cancelled' WHERE id=%s", (sid,))
        db.commit()
    flash('Sale cancelled and stock restored', 'success')
    return redirect(url_for('sales'))


@app.route('/sales/<int:sid>/toggle_paid', methods=['POST'])
@admin_required
def toggle_paid(sid):
    with get_db() as db:
        s = db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone()
        now_paid = 0 if s['paid'] else 1
        db.execute("UPDATE sales SET paid=%s WHERE id=%s", (now_paid, sid))
        if s['customer_id']:
            delta = s['total'] if now_paid else -s['total']
            db.execute("UPDATE contacts SET balance=balance+%s WHERE id=%s", (delta, s['customer_id']))
        if now_paid:
            paid_already = db.execute("SELECT COALESCE(SUM(amount),0) AS s FROM invoice_payments WHERE sale_id=%s", (sid,)).fetchone()['s']
            outstanding = max(0.0, float(s['total']) - float(paid_already))
            if outstanding > 0.005:
                today = date.today().isoformat()
                tid = db.execute(
                    'INSERT INTO transactions(doc_date,type,method,"desc",amount,currency,contact_id,contact,ref_doc) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id',
                    (today, 'income', 'bank', f"Paid (toggle) {s['num']}",
                     outstanding, s.get('currency') or 'GBP', s.get('customer_id'), s.get('customer') or '', s['num'])).fetchone()['id']
                db.execute(
                    "INSERT INTO invoice_payments(sale_id,payment_date,amount,method,notes,created_at,transaction_id,linked) VALUES(%s,%s,%s,%s,%s,%s,%s,0)",
                    (sid, today, outstanding, 'bank', '[toggle]', datetime.utcnow().isoformat(), tid))
        else:
            db.execute("DELETE FROM invoice_payments WHERE sale_id=%s AND notes='[toggle]'", (sid,))
            db.execute("DELETE FROM transactions WHERE ref_doc=%s AND type='income' AND \"desc\" LIKE 'Paid (toggle)%%'", (s['num'],))
        db.commit()
    return redirect(request.referrer or url_for('sales'))


@app.route('/purchases/<int:pid>/toggle_paid', methods=['POST'])
@admin_required
def toggle_purchase_paid(pid):
    with get_db() as db:
        p = db.execute("SELECT * FROM purchases WHERE id=%s", (pid,)).fetchone()
        now_paid = 0 if p['paid'] else 1
        db.execute("UPDATE purchases SET paid=%s WHERE id=%s", (now_paid, pid))
        if now_paid:
            already = db.execute("SELECT COALESCE(SUM(amount::float8),0) AS s FROM transactions WHERE type='expense' AND ref_doc=%s",
                                 (p['num'],)).fetchone()['s']
            rest = float(p['total']) - already
            if rest > 0.005:   # only post what isn't already covered by linked bank entries
                db.execute(
                    'INSERT INTO transactions(doc_date,type,method,"desc",amount,currency,contact_id,contact,ref_doc,category) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                    (date.today().isoformat(), 'expense', 'bank', f"Paid (toggle) {p['num']}",
                     rest, p.get('currency') or 'GBP', p.get('supplier_id'), p.get('supplier') or '', p['num'], 'Stock purchases'))
        else:
            db.execute("DELETE FROM transactions WHERE ref_doc=%s AND type='expense' AND \"desc\" LIKE 'Paid (toggle)%%'", (p['num'],))
        db.commit()
    return redirect(request.referrer or url_for('purchases'))


@app.route('/purchases/<int:pid>/toggle_received', methods=['POST'])
@admin_required
def toggle_purchase_received(pid):
    with get_db() as db:
        p = db.execute("SELECT * FROM purchases WHERE id=%s", (pid,)).fetchone()
        if not p:
            flash('Purchase not found', 'error')
            return redirect(url_for('purchases'))
        if p['status'] == 'cancelled':
            flash('Cancelled purchases cannot be received.', 'error')
            return redirect(request.referrer or url_for('purchases'))
        items = db.execute("SELECT product_id, qty FROM purchase_items WHERE purchase_id=%s", (pid,)).fetchall()
        wid = p['warehouse_id']
        if p['status'] == 'received':
            # Un-receive: remove the stock that receiving added
            db.execute("UPDATE purchases SET status='pending' WHERE id=%s", (pid,))
            for it in items:
                db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s",
                           (it['qty'], it['product_id'], wid))
            flash('Marked as not received — stock reversed.', 'success')
        else:
            # Receive: add stock
            db.execute("UPDATE purchases SET status='received' WHERE id=%s", (pid,))
            for it in items:
                db.execute("INSERT INTO stock(product_id,warehouse_id,qty) VALUES(%s,%s,%s) "
                           "ON CONFLICT(product_id,warehouse_id) DO UPDATE SET qty=stock.qty+excluded.qty",
                           (it['product_id'], wid, it['qty']))
            flash('Marked as received — stock added.', 'success')
        db.commit()
    return redirect(request.referrer or url_for('purchases'))


@app.route('/sales/<int:sid>/archive', methods=['POST'])
@superadmin_required
def archive_sale(sid):
    with get_db() as db:
        s = db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone()
        if s['status'] == 'completed':
            for item in db.execute("SELECT * FROM sale_items WHERE sale_id=%s", (sid,)).fetchall():
                db.execute("UPDATE stock SET qty=qty+%s WHERE product_id=%s AND warehouse_id=%s",
                           (item['qty'], item['product_id'], item['warehouse_id']))
        # snapshot product name then detach product_id so products can be deleted
        db.execute("""UPDATE sale_items SET product_name_snap=COALESCE(
            (SELECT name FROM products WHERE products.id=sale_items.product_id), product_name_snap),
            product_id=NULL WHERE sale_id=%s""", (sid,))
        db.execute("UPDATE sales SET archived=1, status='archived' WHERE id=%s", (sid,))
        db.commit()
    flash('Sale archived', 'success')
    return redirect(url_for('sales'))


@app.route('/sales/<int:sid>/delete', methods=['POST'])
@superadmin_required
def delete_sale(sid):
    with get_db() as db:
        db.execute("DELETE FROM sales WHERE id=%s", (sid,))
        db.commit()
    flash('Sale permanently deleted', 'success')
    return redirect(url_for('sales_archive'))


@app.route('/sales/bulk', methods=['POST'])
@admin_required
def bulk_sales():
    ids = request.form.getlist('ids[]')
    action = request.form.get('action')
    if not ids:
        return redirect(url_for('sales'))
    count = 0
    with get_db() as db:
        for sid in ids:
            s = db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone()
            if not s:
                continue
            if action == 'archive':
                if s['status'] == 'completed':
                    for item in db.execute("SELECT * FROM sale_items WHERE sale_id=%s", (sid,)).fetchall():
                        db.execute("UPDATE stock SET qty=qty+%s WHERE product_id=%s AND warehouse_id=%s",
                                   (item['qty'], item['product_id'], item['warehouse_id']))
                db.execute("""UPDATE sale_items SET product_name_snap=COALESCE(
                    (SELECT name FROM products WHERE products.id=sale_items.product_id), product_name_snap),
                    product_id=NULL WHERE sale_id=%s""", (sid,))
                db.execute("UPDATE sales SET archived=1, status='archived' WHERE id=%s", (sid,))
                count += 1
            elif action == 'cancel':
                if s['status'] == 'completed':
                    for item in db.execute("SELECT * FROM sale_items WHERE sale_id=%s", (sid,)).fetchall():
                        db.execute("UPDATE stock SET qty=qty+%s WHERE product_id=%s AND warehouse_id=%s",
                                   (item['qty'], item['product_id'], item['warehouse_id']))
                    db.execute("UPDATE sales SET status='cancelled' WHERE id=%s", (sid,))
                    count += 1
            elif action == 'delete':
                db.execute("DELETE FROM sales WHERE id=%s", (sid,))
                count += 1
        db.commit()
    flash(f'{count} sale(s) {action}d', 'success')
    return redirect(url_for('sales_archive') if action in ('archive', 'delete') else url_for('sales'))


@app.route('/sales/<int:sid>/export/pdf')
def export_sale_pdf(sid):
    with get_db() as db:
        s = dict(db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone())
        items = [dict(r) for r in db.execute("SELECT si.*, pr.name as product_name, pr.unit, pr.carton_qty, pr.barcode, pr.sku, pr.article FROM sale_items si JOIN products pr ON pr.id=si.product_id WHERE si.sale_id=%s", (sid,)).fetchall()]
        customer = None
        if s.get('customer_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (s['customer_id'],)).fetchone()
            if row:
                customer = dict(row)
    company = get_settings()
    return send_file(io.BytesIO(generate_invoice_pdf(s, items, customer, company)), mimetype='application/pdf', download_name=f"Invoice-{s['num']}.pdf", as_attachment=True)


@app.route('/sales/<int:sid>/whatsapp-link', methods=['POST'])
@admin_required
def whatsapp_invoice_link(sid):
    token = str(uuid.uuid4())
    expires_at = time.time() + 7 * 24 * 3600  # 7 days
    with get_db() as db:
        db.execute("DELETE FROM invoice_tokens WHERE expires_at < %s", (time.time(),))
        db.execute("INSERT INTO invoice_tokens(token, sale_id, expires_at) VALUES(%s,%s,%s)", (token, sid, expires_at))
        db.commit()
    link = request.host_url.rstrip('/') + '/invoice/' + token
    return jsonify({'link': link})


@app.route('/invoice/<token>')
def invoice_pdf_public(token):
    now = time.time()
    with get_db() as db:
        db.execute("DELETE FROM invoice_tokens WHERE expires_at < %s", (now,))
        row = db.execute("SELECT sale_id FROM invoice_tokens WHERE token=%s AND expires_at >= %s", (token, now)).fetchone()
        if not row:
            return 'Link expired or invalid', 404
        sid = row['sale_id']
        s = dict(db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone())
        items = [dict(r) for r in db.execute(
            "SELECT si.*, pr.name as product_name, pr.unit, pr.carton_qty, pr.barcode, pr.sku, pr.article FROM sale_items si JOIN products pr ON pr.id=si.product_id WHERE si.sale_id=%s", (sid,)).fetchall()]
        customer = None
        if s.get('customer_id'):
            row2 = db.execute("SELECT * FROM contacts WHERE id=%s", (s['customer_id'],)).fetchone()
            if row2:
                customer = dict(row2)
    company = get_settings()
    return send_file(io.BytesIO(generate_invoice_pdf(s, items, customer, company)),
                     mimetype='application/pdf',
                     download_name=f"Invoice-{s['num']}.pdf",
                     as_attachment=False)


@app.route('/sales/<int:sid>/delivery-note')
def export_delivery_note(sid):
    with get_db() as db:
        s = dict(db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone())
        items = [dict(r) for r in db.execute(
            "SELECT si.*, pr.name as product_name, pr.unit, pr.carton_qty, pr.barcode, pr.sku, pr.article FROM sale_items si JOIN products pr ON pr.id=si.product_id WHERE si.sale_id=%s", (sid,)).fetchall()]
        customer = None
        if s.get('customer_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (s['customer_id'],)).fetchone()
            if row: customer = dict(row)
    company = get_settings()
    return send_file(io.BytesIO(generate_delivery_note_pdf(s, items, customer, company)),
        mimetype='application/pdf', download_name=f"DeliveryNote-{s['num']}.pdf", as_attachment=True)


def _send_email_resend(api_key, from_addr, to_addr, subject, body, attachments=None):
    """Send via Resend's HTTPS API (works on hosts that block outbound SMTP). Returns (ok, error)."""
    import base64, json as _json, urllib.request, urllib.error
    payload = {
        'from': from_addr,
        'to': [to_addr],
        'subject': subject,
        'text': body,
    }
    if attachments:
        payload['attachments'] = [
            {'filename': fname, 'content': base64.b64encode(fdata).decode('ascii')}
            for fname, fdata, _mime in attachments
        ]
    data = _json.dumps(payload).encode('utf-8')
    req = urllib.request.Request(
        'https://api.resend.com/emails', data=data, method='POST',
        headers={'Authorization': f'Bearer {api_key}', 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            resp.read()
        return True, ''
    except urllib.error.HTTPError as e:
        try:
            detail = e.read().decode('utf-8', 'replace')
        except Exception:
            detail = ''
        return False, f'Resend API error {e.code}: {detail[:300]}'
    except Exception as e:
        return False, f'Resend request failed: {e}'


def _send_email(to_addr, subject, body, attachments=None, settings_dict=None):
    """Send an email. Prefers Resend HTTP API (works where SMTP is blocked),
    falls back to SMTP. Returns (ok, error_message)."""
    s = settings_dict or get_settings()

    # From address — shared by both transports
    smtp_from_setting = (s.get('smtp_from') or '').strip()
    from_addr = smtp_from_setting or (s.get('smtp_user') or s.get('co_email') or '').strip()

    # ── Preferred: Resend HTTP API (env var or setting) ──
    resend_key = (os.environ.get('RESEND_API_KEY') or s.get('resend_api_key') or '').strip()
    if resend_key:
        if not from_addr:
            return False, 'No From address set — add it in Settings → Email.'
        return _send_email_resend(resend_key, from_addr, to_addr, subject, body, attachments)

    # ── Fallback: SMTP (local dev / hosts that allow it) ──
    host = s.get('smtp_host', '').strip()
    port = int(s.get('smtp_port') or 587)
    user = s.get('smtp_user', '').strip()
    pwd = s.get('smtp_pass', '')
    use_tls = bool(s.get('smtp_tls', '1'))
    if not host or not from_addr:
        return False, 'Email not configured — add a Resend API key (recommended) or SMTP details in Settings → Email.'
    msg = EmailMessage()
    msg['Subject'] = subject
    msg['From'] = from_addr
    msg['To'] = to_addr
    msg.set_content(body)
    for fname, fdata, mime in (attachments or []):
        maintype, subtype = mime.split('/', 1)
        msg.add_attachment(fdata, maintype=maintype, subtype=subtype, filename=fname)
    try:
        if port == 465:
            ctx = ssl.create_default_context()
            with smtplib.SMTP_SSL(host, port, context=ctx, timeout=20) as srv:
                if user: srv.login(user, pwd)
                srv.send_message(msg)
        else:
            with smtplib.SMTP(host, port, timeout=20) as srv:
                srv.ehlo()
                if use_tls:
                    srv.starttls(context=ssl.create_default_context())
                    srv.ehlo()
                if user: srv.login(user, pwd)
                srv.send_message(msg)
        return True, ''
    except Exception as e:
        return False, str(e)


def send_payment_reminders():
    """Email outstanding-invoice reminders to customers. Returns (sent_count, failed_count)."""
    from collections import defaultdict
    try:
        week_ago_str = (datetime.now() - timedelta(days=6)).strftime('%Y-%m-%d %H:%M:%S')
        with get_db() as db:
            rows = db.execute("""
                SELECT s.id, s.num, s.doc_date, s.total, s.customer, s.customer_id,
                       c.email, c.name AS cname, c.company,
                       COALESCE((SELECT SUM(ip.amount) FROM invoice_payments ip WHERE ip.sale_id=s.id), 0) AS paid_amount
                FROM sales s
                LEFT JOIN contacts c ON c.id = s.customer_id
                WHERE s.status='completed' AND s.archived=0 AND s.paid=0
                  AND (c.email IS NOT NULL AND c.email != '')
                  -- only once the invoice is past its due date (fallback: 7 days after issue)
                  AND COALESCE(NULLIF(s.due_date,''), to_char(s.doc_date::date + 7, 'YYYY-MM-DD')) < CURRENT_DATE::TEXT
                  -- ignore rounding leftovers: at least 1p must still be owed
                  AND s.total - COALESCE((SELECT SUM(ip.amount) FROM invoice_payments ip WHERE ip.sale_id=s.id), 0) >= 0.01
                ORDER BY c.email, s.doc_date
            """).fetchall()

        if not rows:
            return 0, 0

        company = get_settings()
        co_name = company.get('co_company', 'NEON')
        now_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        by_email = defaultdict(list)
        for r in rows:
            by_email[r['email']].append(dict(r))

        sent = 0
        failed = 0

        for email, invoices in by_email.items():
            # Only include invoices not already reminded in the last 6 days
            with get_db() as db:
                to_remind = []
                for inv in invoices:
                    already = db.execute(
                        "SELECT 1 FROM payment_reminders WHERE sale_id=%s AND sent_at>%s",
                        (inv['id'], week_ago_str)
                    ).fetchone()
                    if not already:
                        to_remind.append(inv)

            if not to_remind:
                continue

            customer_name = (to_remind[0].get('company') or to_remind[0].get('cname') or
                             to_remind[0].get('customer') or 'Valued Customer')
            total_outstanding = sum(inv['total'] - inv['paid_amount'] for inv in to_remind)

            lines = '\n'.join(
                f"  • Invoice {inv['num']} (dated {fmt_dmy(inv['doc_date'])}) — \xa3{inv['total'] - inv['paid_amount']:,.2f} outstanding"
                for inv in to_remind
            )
            body = (
                f"Dear {customer_name},\n\n"
                f"This is a friendly payment reminder. The following invoice(s) remain outstanding:\n\n"
                f"{lines}\n\n"
                f"Total Outstanding: \xa3{total_outstanding:,.2f}\n\n"
                f"Please arrange payment at your earliest convenience. "
                f"If you have already sent payment, please disregard this message.\n\n"
                f"If you have any questions, please do not hesitate to contact us.\n\n"
                f"Kind regards,\n{co_name}"
            )
            suffix = 's' if len(to_remind) > 1 else ''
            subject = f"Payment Reminder — {len(to_remind)} Invoice{suffix} Outstanding | {co_name}"

            ok, _ = _send_email(email, subject=subject, body=body)
            if ok:
                with get_db() as db:
                    for inv in to_remind:
                        db.execute(
                            "INSERT INTO payment_reminders(sale_id,sent_at,sent_to) VALUES(%s,%s,%s)",
                            (inv['id'], now_str, email)
                        )
                sent += 1
            else:
                failed += 1

        return sent, failed
    except Exception as e:
        app.logger.error(f'send_payment_reminders error: {e}')
        return 0, 0


@app.route('/settings/email/test', methods=['POST'])
@admin_required
def settings_email_test():
    is_ajax = request.headers.get('X-Requested-With') == 'XMLHttpRequest' or request.args.get('ajax')
    to_addr = (request.form.get('to') or '').strip()
    if not to_addr:
        if is_ajax:
            return jsonify({'ok': False, 'error': 'Enter a test recipient email'}), 400
        flash('Enter a test recipient email', 'error')
        return redirect(url_for('settings_page'))
    settings = get_settings()
    body = (
        f"This is a test email from your NEON installation.\n\n"
        f"If you received this in your inbox, your SMTP is correctly configured.\n"
        f"If it ended up in spam, check the From address matches the SMTP user, "
        f"and ask your hosting provider about SPF / DKIM / DMARC records for your domain.\n\n"
        f"SMTP host: {settings.get('smtp_host','')}\n"
        f"SMTP port: {settings.get('smtp_port','')}\n"
        f"From: {settings.get('smtp_from','')}\n"
    )
    ok, err = _send_email(to_addr,
                          subject='NEON SMTP test email',
                          body=body,
                          settings_dict=settings)
    if is_ajax:
        if ok:
            return jsonify({'ok': True, 'message': f'Test email sent to {to_addr}. Check inbox AND spam folder.'})
        return jsonify({'ok': False, 'error': err or 'Unknown error'}), 400
    if ok:
        flash(f'Test email sent to {to_addr}. Check your inbox AND spam folder.', 'success')
    else:
        flash(f'Test failed: {err}', 'error')
    return redirect(url_for('settings_page'))


@app.route('/admin/send-reminders', methods=['POST'])
@admin_required
def admin_send_reminders():
    now_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    sent, failed = send_payment_reminders()
    with get_db() as db:
        db.execute(
            "INSERT INTO settings(key,value) VALUES('reminder_last_run',%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
            (now_str,)
        )
    if sent > 0:
        flash(f'Sent {sent} reminder email(s).', 'success')
    elif failed > 0:
        flash(f'Sending failed for {failed} customer(s). Check SMTP settings.', 'error')
    else:
        flash('No reminders to send — all invoices are paid or recently reminded.', 'success')
    return redirect(url_for('settings_page'))


@app.route('/sales/<int:sid>/email', methods=['POST'])
@admin_required
def email_invoice(sid):
    with get_db() as db:
        s_row = db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone()
        if not s_row:
            flash('Invoice not found', 'error')
            return redirect(url_for('sales'))
        s = dict(s_row)
        items = [dict(r) for r in db.execute(
            "SELECT si.*, pr.name as product_name, pr.unit, pr.carton_qty, pr.barcode, pr.sku, pr.article FROM sale_items si JOIN products pr ON pr.id=si.product_id WHERE si.sale_id=%s",
            (sid,)).fetchall()]
        customer = None
        if s.get('customer_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (s['customer_id'],)).fetchone()
            if row: customer = dict(row)
    company = get_settings()
    to_addr = (request.form.get('to') or '').strip()
    if not to_addr:
        to_addr = (customer or {}).get('email', '').strip()
    if not to_addr:
        flash('No recipient email — add one to the customer or enter it manually.', 'error')
        return redirect(url_for('view_sale', sid=sid))
    subject = request.form.get('subject') or f"Invoice {s.get('num', '')} from {company.get('co_company', 'us')}"
    body = request.form.get('body') or (
        f"Hello,\n\nPlease find attached your invoice {s.get('num', '')} dated {fmt_dmy(s.get('doc_date', ''))}.\n\n"
        f"Total: £{s.get('total', 0):.2f}\n\nThank you for your business.\n\n"
        f"{company.get('co_company') or company.get('co_name') or ''}"
    )
    pdf_bytes = generate_invoice_pdf(s, items, customer, company)
    ok, err = _send_email(to_addr,
                          subject=subject,
                          body=body,
                          attachments=[(f"Invoice-{s.get('num','')}.pdf", pdf_bytes, 'application/pdf')],
                          settings_dict=company)
    if ok:
        flash(f'Invoice emailed to {to_addr}', 'success')
    else:
        flash(f'Failed to send email: {err}', 'error')
    return redirect(url_for('view_sale', sid=sid))


@app.route('/sales/<int:sid>/export/excel')
def export_sale_excel(sid):
    with get_db() as db:
        s = dict(db.execute("SELECT * FROM sales WHERE id=%s", (sid,)).fetchone())
        items = [dict(r) for r in db.execute("SELECT si.*, pr.name as product_name, pr.unit, pr.carton_qty FROM sale_items si JOIN products pr ON pr.id=si.product_id WHERE si.sale_id=%s", (sid,)).fetchall()]
        customer = None
        if s.get('customer_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (s['customer_id'],)).fetchone()
            if row: customer = dict(row)
    company = get_settings()
    return send_file(io.BytesIO(generate_excel(s['num'], s, items, doc_type='sale', contact=customer, company=company)), mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', download_name=f"{s['num']}.xlsx", as_attachment=True)


# ── Transfers ────────────────────────────────────────────────────────────────

@app.route('/transfers')
def transfers():
    with get_db() as db:
        rows = db.execute("""SELECT t.*, p.name as product_name, p.unit, w1.name as from_name, w2.name as to_name
            FROM transfers t JOIN products p ON p.id=t.product_id
            JOIN warehouses w1 ON w1.id=t.from_wh_id JOIN warehouses w2 ON w2.id=t.to_wh_id
            ORDER BY t.doc_date DESC""").fetchall()
    return render_template('transfers.html', transfers=rows)


@app.route('/transfers/add', methods=['GET', 'POST'])
@admin_required
def add_transfer():
    with get_db() as db:
        warehouses = db.execute("SELECT * FROM warehouses").fetchall()
        products = db.execute("SELECT * FROM products ORDER BY name").fetchall()
        if request.method == 'POST':
            pid = int(request.form['product_id'])
            from_id, to_id = int(request.form['from_wh_id']), int(request.form['to_wh_id'])
            qty = float(request.form['qty'])
            if from_id == to_id:
                flash('Source and destination must be different', 'error')
                return render_template('transfer_form.html', warehouses=warehouses, products=products, today=date.today().isoformat())
            avail = db.execute("SELECT qty FROM stock WHERE product_id=%s AND warehouse_id=%s", (pid, from_id)).fetchone()
            if not avail or avail['qty'] < qty:
                flash('Not enough stock in source warehouse', 'error')
                return render_template('transfer_form.html', warehouses=warehouses, products=products, today=date.today().isoformat())
            db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s", (qty, pid, from_id))
            db.execute("INSERT INTO stock(product_id,warehouse_id,qty) VALUES(%s,%s,%s) ON CONFLICT(product_id,warehouse_id) DO UPDATE SET qty=stock.qty+excluded.qty", (pid, to_id, qty))
            db.execute("INSERT INTO transfers(doc_date,from_wh_id,to_wh_id,product_id,qty,notes) VALUES(%s,%s,%s,%s,%s,%s)",
                (request.form['doc_date'], from_id, to_id, pid, qty, request.form.get('notes','')))
            db.commit()
            flash('Transfer completed', 'success')
            return redirect(url_for('transfers'))
    return render_template('transfer_form.html', warehouses=warehouses, products=products, today=date.today().isoformat())


# ── Quotes ───────────────────────────────────────────────────────────────────

@app.route('/quotes')
def quotes():
    with get_db() as db:
        rows = db.execute("SELECT * FROM quotes ORDER BY doc_date DESC, id DESC").fetchall()
    return render_template('quotes.html', quotes=rows)


@app.route('/quotes/add', methods=['GET', 'POST'])
@admin_required
def add_quote():
    with get_db() as db:
        customers = [dict(r) for r in db.execute("SELECT * FROM contacts WHERE type='customer' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()]
        warehouses = [dict(r) for r in db.execute("SELECT * FROM warehouses").fetchall()]
        products = [dict(r) for r in db.execute("SELECT p.*, COALESCE((SELECT SUM(qty) FROM stock WHERE product_id=p.id), 0) as stock_total FROM products p ORDER BY p.name").fetchall()]
        discounts = db.execute("SELECT * FROM discounts WHERE active=1").fetchall()
        if request.method == 'POST':
            global_disc = float(request.form.get('global_discount', 0))
            tax_pct = float(request.form.get('tax_pct', 0))
            pids = request.form.getlist('product_id[]')
            wids = request.form.getlist('warehouse_id[]')
            qtys = request.form.getlist('qty[]')
            prices = request.form.getlist('price[]')
            disc_pcts = request.form.getlist('discount_pct[]')
            subtotal = sum(float(q)*float(p)*(1-float(d)/100) for q,p,d in zip(qtys,prices,disc_pcts) if q and p) * (1 - global_disc/100)
            tax_amount = subtotal * tax_pct / 100
            total = subtotal + tax_amount
            num = next_num('QUO', 'quotes')
            customer_id = request.form.get('customer_id') or None
            cur = db.execute(
                "INSERT INTO quotes(num,doc_date,expiry_date,customer,customer_id,subtotal,total,discount,tax_pct,tax_amount,currency,status,notes) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                (num, request.form['doc_date'], request.form.get('expiry_date',''),
                 request.form['customer'], customer_id, subtotal, total, global_disc,
                 tax_pct, tax_amount, request.form.get('currency','GBP'), 'draft', request.form.get('notes','')))
            qid = cur.fetchone()['id']
            for pid, wid, qty, price, disc in zip(pids, wids, qtys, prices, disc_pcts):
                if pid and float(qty) > 0:
                    db.execute("INSERT INTO quote_items(quote_id,product_id,warehouse_id,qty,price,discount_pct) VALUES(%s,%s,%s,%s,%s,%s)",
                        (qid, int(pid), int(wid), float(qty), float(price), float(disc)))
            db.commit()
            flash(f'Quote {num} created', 'success')
            return redirect(url_for('view_quote', qid=qid))
    return render_template('quote_form.html', quote=None, items=None,
        customers=customers, warehouses=warehouses, products=products, discounts=discounts,
        today=date.today().isoformat())


@app.route('/quotes/<int:qid>')
def view_quote(qid):
    with get_db() as db:
        q = db.execute("SELECT * FROM quotes WHERE id=%s", (qid,)).fetchone()
        items = db.execute(
            "SELECT qi.*, pr.name as product_name, pr.unit, w.name as wh_name FROM quote_items qi JOIN products pr ON pr.id=qi.product_id JOIN warehouses w ON w.id=qi.warehouse_id WHERE qi.quote_id=%s",
            (qid,)).fetchall()
        customer = None
        if q and q['customer_id']:
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (q['customer_id'],)).fetchone()
            if row: customer = dict(row)
    company = get_settings()
    return render_template('quote_view.html', quote=q, items=items, customer=customer, company=company)


@app.route('/quotes/<int:qid>/edit', methods=['GET', 'POST'])
@admin_required
def edit_quote(qid):
    with get_db() as db:
        quote = db.execute("SELECT * FROM quotes WHERE id=%s", (qid,)).fetchone()
        if not quote:
            flash('Quote not found', 'error')
            return redirect(url_for('quotes'))
        customers = [dict(r) for r in db.execute("SELECT * FROM contacts WHERE type='customer' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()]
        warehouses = [dict(r) for r in db.execute("SELECT * FROM warehouses").fetchall()]
        products = [dict(r) for r in db.execute("SELECT p.*, COALESCE((SELECT SUM(qty) FROM stock WHERE product_id=p.id), 0) as stock_total FROM products p ORDER BY p.name").fetchall()]
        discounts = db.execute("SELECT * FROM discounts WHERE active=1").fetchall()
        items = [dict(r) for r in db.execute("SELECT * FROM quote_items WHERE quote_id=%s", (qid,)).fetchall()]
        if request.method == 'POST':
            pids = request.form.getlist('product_id[]')
            wids = request.form.getlist('warehouse_id[]')
            qtys = request.form.getlist('qty[]')
            prices = request.form.getlist('price[]')
            disc_pcts = request.form.getlist('discount_pct[]')
            global_disc = float(request.form.get('global_discount', 0))
            tax_pct = float(request.form.get('tax_pct', 0))
            subtotal = sum(float(q)*float(p)*(1-float(d)/100) for q,p,d in zip(qtys,prices,disc_pcts) if q and p) * (1 - global_disc/100)
            tax_amount = subtotal * tax_pct / 100
            total = subtotal + tax_amount
            customer_id = request.form.get('customer_id') or None
            db.execute("UPDATE quotes SET doc_date=%s,expiry_date=%s,customer=%s,customer_id=%s,subtotal=%s,total=%s,discount=%s,tax_pct=%s,tax_amount=%s,currency=%s,notes=%s WHERE id=%s",
                (request.form['doc_date'], request.form.get('expiry_date',''),
                 request.form['customer'], customer_id, subtotal, total, global_disc,
                 tax_pct, tax_amount, request.form.get('currency','GBP'), request.form.get('notes',''), qid))
            db.execute("DELETE FROM quote_items WHERE quote_id=%s", (qid,))
            for pid, wid, qty, price, disc in zip(pids, wids, qtys, prices, disc_pcts):
                if pid and float(qty) > 0:
                    db.execute("INSERT INTO quote_items(quote_id,product_id,warehouse_id,qty,price,discount_pct) VALUES(%s,%s,%s,%s,%s,%s)",
                        (qid, int(pid), int(wid), float(qty), float(price), float(disc)))
            db.commit()
            flash(f'Quote {quote["num"]} updated', 'success')
            return redirect(url_for('view_quote', qid=qid))
    return render_template('quote_form.html', quote=dict(quote), items=items,
        customers=customers, warehouses=warehouses, products=products, discounts=discounts)


@app.route('/quotes/<int:qid>/status', methods=['POST'])
@admin_required
def update_quote_status(qid):
    status = request.form.get('status')
    if status in ('draft', 'sent', 'accepted', 'rejected', 'expired'):
        with get_db() as db:
            db.execute("UPDATE quotes SET status=%s WHERE id=%s", (status, qid))
            db.commit()
    return redirect(url_for('view_quote', qid=qid))


@app.route('/quotes/<int:qid>/convert', methods=['POST'])
@admin_required
def convert_quote(qid):
    with get_db() as db:
        q = db.execute("SELECT * FROM quotes WHERE id=%s", (qid,)).fetchone()
        items = db.execute("SELECT * FROM quote_items WHERE quote_id=%s", (qid,)).fetchall()
        errors = []
        for item in items:
            avail = db.execute("SELECT qty FROM stock WHERE product_id=%s AND warehouse_id=%s", (item['product_id'], item['warehouse_id'])).fetchone()
            available = avail['qty'] if avail else 0
            if available < item['qty']:
                pname = db.execute("SELECT name FROM products WHERE id=%s", (item['product_id'],)).fetchone()['name']
                errors.append(f'Not enough stock for {pname} (available: {available:.2f})')
        if errors:
            for e in errors: flash(e, 'error')
            return redirect(url_for('view_quote', qid=qid))
        num = next_num('INV', 'sales')
        cur = db.execute(
            "INSERT INTO sales(num,doc_date,customer,customer_id,subtotal,total,discount,tax_pct,tax_amount,currency,status,notes) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
            (num, date.today().isoformat(), q['customer'], q['customer_id'], q['subtotal'], q['total'],
             q['discount'], q['tax_pct'], q['tax_amount'], q['currency'], 'completed', f'Converted from {q["num"]}'))
        sale_id = cur.fetchone()['id']
        db.execute("UPDATE sales SET due_date=%s WHERE id=%s",
                   (_due_from(date.today().isoformat(), _terms_for(db, q['customer_id'])), sale_id))
        cost_by_id = {r['id']: r['cost'] or 0 for r in db.execute(
            "SELECT id, cost FROM products WHERE id = ANY(%s)", ([item['product_id'] for item in items],)).fetchall()}
        for item in items:
            db.execute("INSERT INTO sale_items(sale_id,product_id,warehouse_id,qty,price,discount_pct,cost) VALUES(%s,%s,%s,%s,%s,%s,%s)",
                (sale_id, item['product_id'], item['warehouse_id'], item['qty'], item['price'], item['discount_pct'],
                 cost_by_id.get(item['product_id'], 0)))
            db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s", (item['qty'], item['product_id'], item['warehouse_id']))
        db.execute("UPDATE quotes SET status='accepted' WHERE id=%s", (qid,))
        db.commit()
    flash(f'Quote converted to sale {num}', 'success')
    return redirect(url_for('view_sale', sid=sale_id))


@app.route('/quotes/<int:qid>/delete', methods=['POST'])
@superadmin_required
def delete_quote(qid):
    with get_db() as db:
        db.execute("DELETE FROM quotes WHERE id=%s", (qid,))
        db.commit()
    flash('Quote deleted', 'success')
    return redirect(url_for('quotes'))


@app.route('/quotes/bulk', methods=['POST'])
@admin_required
def bulk_quotes():
    ids = request.form.getlist('ids[]')
    action = request.form.get('action')
    if not ids:
        return redirect(url_for('quotes'))
    count = 0
    with get_db() as db:
        for qid in ids:
            if action == 'delete':
                db.execute("DELETE FROM quotes WHERE id=%s", (qid,))
            elif action in ('draft', 'sent', 'accepted', 'rejected', 'expired'):
                db.execute("UPDATE quotes SET status=%s WHERE id=%s", (action, qid))
            count += 1
        db.commit()
    flash(f'{count} quote(s) updated', 'success')
    return redirect(url_for('quotes'))


@app.route('/quotes/<int:qid>/export/pdf')
def export_quote_pdf(qid):
    with get_db() as db:
        q = dict(db.execute("SELECT * FROM quotes WHERE id=%s", (qid,)).fetchone())
        items = [dict(r) for r in db.execute(
            "SELECT qi.*, pr.name as product_name, pr.unit, pr.barcode, pr.sku, pr.article FROM quote_items qi JOIN products pr ON pr.id=qi.product_id WHERE qi.quote_id=%s",
            (qid,)).fetchall()]
        customer = None
        if q.get('customer_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (q['customer_id'],)).fetchone()
            if row:
                customer = dict(row)
        company = get_settings()
    return send_file(io.BytesIO(generate_invoice_pdf(q, items, customer, company, doc_title='QUOTE')),
        mimetype='application/pdf', download_name=f"{q['num']}.pdf", as_attachment=True)


@app.route('/quotes/<int:qid>/email', methods=['POST'])
@admin_required
def email_quote(qid):
    with get_db() as db:
        q_row = db.execute("SELECT * FROM quotes WHERE id=%s", (qid,)).fetchone()
        if not q_row:
            flash('Quote not found', 'error')
            return redirect(url_for('quotes'))
        q = dict(q_row)
        items = [dict(r) for r in db.execute(
            "SELECT qi.*, pr.name as product_name, pr.unit, pr.barcode, pr.sku, pr.article FROM quote_items qi JOIN products pr ON pr.id=qi.product_id WHERE qi.quote_id=%s",
            (qid,)).fetchall()]
        customer = None
        if q.get('customer_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (q['customer_id'],)).fetchone()
            if row: customer = dict(row)
    company = get_settings()
    to_addr = (request.form.get('to') or '').strip()
    if not to_addr:
        to_addr = (customer or {}).get('email', '').strip()
    if not to_addr:
        flash('No recipient email — add one to the customer or enter it manually.', 'error')
        return redirect(url_for('view_quote', qid=qid))
    subject = request.form.get('subject') or f"Quote {q.get('num', '')} from {company.get('co_company', 'us')}"
    body = request.form.get('body') or (
        f"Hello,\n\nPlease find attached our quote {q.get('num', '')} dated {fmt_dmy(q.get('doc_date', ''))}.\n\n"
        f"Total: £{q.get('total', 0):.2f}\n\nValid until: {fmt_dmy(q.get('expiry_date')) or 'on request'}\n\n"
        f"Please do not hesitate to contact us if you have any questions.\n\n"
        f"{company.get('co_company') or company.get('co_name') or ''}"
    )
    pdf_bytes = generate_invoice_pdf(q, items, customer, company, doc_title='QUOTE')
    ok, err = _send_email(to_addr, subject=subject, body=body,
                          attachments=[(f"{q.get('num','')}.pdf", pdf_bytes, 'application/pdf')],
                          settings_dict=company)
    if ok:
        flash(f'Quote emailed to {to_addr}', 'success')
        with get_db() as db:
            db.execute("UPDATE quotes SET status='sent' WHERE id=%s AND status='draft'", (qid,))
            db.commit()
    else:
        flash(f'Failed to send email: {err}', 'error')
    return redirect(url_for('view_quote', qid=qid))


# ── TTNs ─────────────────────────────────────────────────────────────────────

@app.route('/ttns')
def ttns():
    with get_db() as db:
        rows = db.execute("SELECT * FROM ttns ORDER BY doc_date DESC").fetchall()
    return render_template('ttns.html', ttns=rows)


@app.route('/ttns/add', methods=['GET', 'POST'])
@admin_required
def add_ttn():
    if request.method == 'POST':
        with get_db() as db:
            num = next_num('TTN', 'ttns')
            db.execute("INSERT INTO ttns(num,doc_date,sender,receiver,carrier,ref_doc,status,notes) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)",
                (num, request.form['doc_date'], request.form.get('sender',''), request.form.get('receiver',''),
                 request.form.get('carrier',''), request.form.get('ref_doc',''),
                 request.form.get('status','in_transit'), request.form.get('notes','')))
            db.commit()
        flash(f'TTN {num} created', 'success')
        return redirect(url_for('ttns'))
    return render_template('ttn_form.html', ttn=None, today=date.today().isoformat())


@app.route('/ttns/edit/<int:tid>', methods=['GET', 'POST'])
@admin_required
def edit_ttn(tid):
    with get_db() as db:
        ttn = db.execute("SELECT * FROM ttns WHERE id=%s", (tid,)).fetchone()
        if request.method == 'POST':
            db.execute("UPDATE ttns SET doc_date=%s,sender=%s,receiver=%s,carrier=%s,ref_doc=%s,status=%s,notes=%s WHERE id=%s",
                (request.form['doc_date'], request.form.get('sender',''), request.form.get('receiver',''),
                 request.form.get('carrier',''), request.form.get('ref_doc',''),
                 request.form.get('status','in_transit'), request.form.get('notes',''), tid))
            db.commit()
            flash('TTN updated', 'success')
            return redirect(url_for('ttns'))
    return render_template('ttn_form.html', ttn=ttn, today=date.today().isoformat())


# ── Finance ──────────────────────────────────────────────────────────────────

@app.route('/finance')
def finance():
    method   = request.args.get('method', '')
    date_from = request.args.get('date_from', '')
    date_to   = request.args.get('date_to', '')
    cat       = request.args.get('cat', '')
    with get_db() as db:
        _post_recurring_soon(db, every=0)      # Finance always shows what's due
        base = "SELECT * FROM transactions WHERE 1=1"
        params = []
        if method:     base += " AND method=%s";    params.append(method)
        if date_from:  base += " AND doc_date>=%s"; params.append(date_from)
        if date_to:    base += " AND doc_date<=%s"; params.append(date_to)
        # Summary metrics and the category breakdown respect the same filters
        where = base[len("SELECT * FROM transactions"):]
        list_sql, list_params = base, list(params)
        if cat == '__none__':
            list_sql += " AND type='expense' AND COALESCE(category,'')=''"
        elif cat:
            list_sql += " AND type='expense' AND category=%s"; list_params.append(cat)
        rows, sums, allocs, by_cat = db.batch(
            (list_sql + " ORDER BY doc_date DESC", list_params),
            ("""SELECT
                  COALESCE(SUM(amount::float8) FILTER (WHERE type='income'), 0)                    AS income,
                  COALESCE(SUM(amount::float8) FILTER (WHERE type='expense'), 0)                   AS expenses,
                  COALESCE(SUM(amount::float8) FILTER (WHERE type='income'  AND method='cash'), 0) AS cash_in,
                  COALESCE(SUM(amount::float8) FILTER (WHERE type='expense' AND method='cash'), 0) AS cash_out,
                  COALESCE(SUM(amount::float8) FILTER (WHERE type='income'  AND method='bank'), 0) AS bank_in,
                  COALESCE(SUM(amount::float8) FILTER (WHERE type='expense' AND method='bank'), 0) AS bank_out
                FROM transactions""" + where, params),
            """SELECT transaction_id AS tid, SUM(amount::float8) AS s FROM invoice_payments
               WHERE transaction_id IS NOT NULL GROUP BY 1""",
            ("""SELECT COALESCE(NULLIF(category,''), '') AS category, SUM(amount::float8) AS total, COUNT(*) AS n
                FROM transactions""" + where + " AND type='expense' AND COALESCE(category,'') <> 'Unrecorded costs (adjustment)'"
                " GROUP BY 1 ORDER BY total DESC", params))
        sums = sums[0]
        exp_total = sum(c['total'] for c in by_cat) or 0
        breakdown = [dict(c, pct=(c['total'] / exp_total * 100) if exp_total else 0) for c in by_cat]
        categories = _expense_categories(db)
        # Link status per entry: what's attached to invoices / purchases, and what isn't yet
        alloc = {a['tid']: a['s'] for a in allocs}
        for r in rows:
            a = alloc.get(r['id'], 0)
            ref = (r.get('ref_doc') or '').strip()
            r['linked_to'] = ref
            if r['type'] == 'income':
                r['free'] = round((r['amount'] or 0) - a, 2) if (a or not ref) else 0
            else:
                # only stock-type spending is expected to match a purchase
                not_stock = (r.get('category') or '') not in ('', 'Stock purchases')
                r['free'] = 0 if ref or not_stock or (r.get('desc') or '').startswith('Bank reconciliation adjustment') else (r['amount'] or 0)
            r['can_link'] = r['free'] >= 0.01
            rate = _tx_vat_rate(r)
            if r['type'] == 'income':
                r['vat_label'] = ('Not a sale' if r.get('vat_exclude') else
                                  (f"Sale · {rate:g}% VAT" if r['can_link'] else ''))
            else:
                r['vat_label'] = (f"VAT {rate:g}%" if (rate and not ref) else '')
        income, expenses = sums['income'], sums['expenses']
        cash_in, cash_out = sums['cash_in'], sums['cash_out']
        bank_in, bank_out = sums['bank_in'], sums['bank_out']
    return render_template('finance.html', transactions=rows, income=income, expenses=expenses,
        net=income-expenses, cash_balance=cash_in-cash_out, bank_balance=bank_in-bank_out,
        method=method, date_from=date_from, date_to=date_to, cat=cat,
        breakdown=breakdown, exp_total=exp_total, categories=categories,
        periods=_finance_periods())


def _finance_periods():
    """Quick date ranges for the Finance filters."""
    t = date.today()
    first = t.replace(day=1)
    last_month_end = first - timedelta(days=1)
    return [
        ('This month', first.isoformat(), t.isoformat()),
        ('Last month', last_month_end.replace(day=1).isoformat(), last_month_end.isoformat()),
        ('Last 3 months', (first - timedelta(days=62)).replace(day=1).isoformat(), t.isoformat()),
        ('This year', t.replace(month=1, day=1).isoformat(), t.isoformat()),
        ('All time', '', ''),
    ]


@app.route('/finance/add', methods=['GET', 'POST'])
@admin_required
def add_transaction():
    with get_db() as db:
        contacts = db.execute("SELECT id, name FROM contacts ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()
        if request.method == 'POST':
            contact_id = request.form.get('contact_id') or None
            contact_name = ''
            if contact_id:
                c = db.execute("SELECT name FROM contacts WHERE id=%s", (contact_id,)).fetchone()
                contact_name = c['name'] if c else ''
            cat = _clean_category(request.form.get('category')) if request.form['type'] == 'expense' else ''
            tid = db.execute('INSERT INTO transactions(doc_date,type,method,"desc",amount,currency,contact_id,contact,ref_doc,category) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id',
                (request.form['doc_date'], request.form['type'], request.form.get('method','cash'),
                 request.form['desc'], float(request.form.get('amount', 0)),
                 request.form.get('currency','GBP'), contact_id, contact_name, request.form.get('ref_doc',''), cat)).fetchone()['id']
            db.execute("UPDATE transactions SET vat_rate=%s, vat_exclude=%s WHERE id=%s", _vat_choice_to_db(request.form.get('vat')) + (tid,))
            if request.form['type'] == 'expense' and request.form.get('repeat_monthly'):
                d0 = (request.form['doc_date'] or date.today().isoformat())[:10]
                rid = db.execute("""INSERT INTO recurring_expenses("desc",amount,category,method,contact_id,contact,day_of_month,start_date,last_posted)
                                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                                 (request.form['desc'], float(request.form.get('amount', 0)), cat, request.form.get('method', 'cash'),
                                  contact_id, contact_name, min(int(d0[8:10]), 28), d0, d0[:7])).fetchone()['id']
                db.execute("UPDATE transactions SET recurring_id=%s WHERE id=%s", (rid, tid))
            db.commit()
            flash('Transaction added' + (' and set to repeat monthly' if request.form['type'] == 'expense' and request.form.get('repeat_monthly') else ''), 'success')
            return redirect(url_for('finance'))
        categories = _expense_categories(db)
    return render_template('transaction_form.html', contacts=contacts, categories=categories, today=date.today().isoformat(),
                           cat_vat=CATEGORY_VAT_DEFAULT, out_of_scope=sorted(VAT_OUT_OF_SCOPE))


@app.route('/finance/edit/<int:tid>', methods=['GET', 'POST'])
@admin_required
def edit_transaction(tid):
    with get_db() as db:
        t = db.execute("SELECT * FROM transactions WHERE id=%s", (tid,)).fetchone()
        contacts = db.execute("SELECT id, name FROM contacts ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()
        if request.method == 'POST':
            contact_id = request.form.get('contact_id') or None
            contact_name = ''
            if contact_id:
                c = db.execute("SELECT name FROM contacts WHERE id=%s", (contact_id,)).fetchone()
                contact_name = c['name'] if c else ''
            linked_amt = _tx_allocated(db, tid)
            if linked_amt > 0.005 and (request.form['type'] != 'income' or float(request.form.get('amount', 0)) < linked_amt - 0.005):
                flash(f'£{linked_amt:,.2f} of this entry is linked to invoices — unlink it first (Finance → Link) before lowering the amount or changing its type', 'error')
                return redirect(url_for('edit_transaction', tid=tid))
            if linked_amt > 0.005:   # keep the reference the links maintain
                request_ref = t['ref_doc']
            else:
                request_ref = request.form.get('ref_doc', '')
            cat = _clean_category(request.form.get('category')) if request.form['type'] == 'expense' else ''
            db.execute('UPDATE transactions SET category=%s WHERE id=%s', (cat, tid))
            db.execute("UPDATE transactions SET vat_rate=%s, vat_exclude=%s WHERE id=%s", _vat_choice_to_db(request.form.get('vat')) + (tid,))
            db.execute('UPDATE transactions SET doc_date=%s,type=%s,method=%s,"desc"=%s,amount=%s,currency=%s,contact_id=%s,contact=%s,ref_doc=%s WHERE id=%s',
                (request.form['doc_date'], request.form['type'], request.form.get('method','cash'),
                 request.form['desc'], float(request.form.get('amount', 0)),
                 request.form.get('currency','GBP'), contact_id, contact_name, request_ref, tid))
            db.commit()
            flash('Transaction updated', 'success')
            return redirect(url_for('finance'))
        categories = _expense_categories(db)
    return render_template('transaction_form.html', transaction=t, contacts=contacts, categories=categories, today=date.today().isoformat(),
                           cat_vat=CATEGORY_VAT_DEFAULT, out_of_scope=sorted(VAT_OUT_OF_SCOPE))


@app.route('/finance/delete/<int:tid>', methods=['POST'])
@superadmin_required
def delete_transaction(tid):
    with get_db() as db:
        t = db.execute("SELECT type, ref_doc FROM transactions WHERE id=%s", (tid,)).fetchone()
        sale_ids = [r['sale_id'] for r in db.execute(
            "DELETE FROM invoice_payments WHERE transaction_id=%s RETURNING sale_id", (tid,)).fetchall()]
        db.execute("DELETE FROM transactions WHERE id=%s", (tid,))
        for sid in set(sale_ids):
            _sale_recompute_paid(db, sid)
        if t and t['type'] == 'expense' and t['ref_doc']:
            _purchase_recompute_paid(db, t['ref_doc'])
        db.commit()
    flash('Transaction deleted' + (f' and removed from {len(set(sale_ids))} invoice(s)' if sale_ids else ''), 'success')
    return redirect(url_for('finance'))


# ── Payment terms / due dates ────────────────────────────────────────────────

TERMS_CHOICES = [(0, 'Due on receipt'), (7, '7 days'), (14, '14 days'), (30, '30 days'), (60, '60 days')]


def _default_terms(db=None):
    try:
        v = (get_settings().get('default_terms_days') or '7').strip()
        return max(0, int(float(v)))
    except (TypeError, ValueError):
        return 7


def _terms_for(db, customer_id):
    if customer_id:
        r = db.execute("SELECT payment_terms FROM contacts WHERE id=%s", (customer_id,)).fetchone()
        if r and r['payment_terms'] is not None:
            return int(r['payment_terms'])
    return _default_terms()


def _due_from(doc_date, days):
    try:
        return (date.fromisoformat(str(doc_date)[:10]) + timedelta(days=int(days))).isoformat()
    except (TypeError, ValueError):
        return ''


def _form_due_date(db, form, customer_id):
    """Due date typed on the form if valid, else invoice date + the customer's terms."""
    d = (form.get('due_date') or '').strip()
    try:
        return date.fromisoformat(d).isoformat()
    except ValueError:
        return _due_from(form.get('doc_date'), _terms_for(db, customer_id))


# ── Expense categories ───────────────────────────────────────────────────────

EXPENSE_CATEGORIES = [
    'Stock purchases', 'Shipping & delivery', 'Import duty & customs', 'Rent & rates',
    'Wages & salaries', 'VAT & HMRC', 'Utilities', 'Software & subscriptions',
    'Bank & card fees', 'Fuel & travel', 'Marketing & advertising', 'Office & supplies',
    'Insurance', 'Accountant & legal', 'Repairs & maintenance', 'Drawings (owner)', 'Other',
]


# Default VAT included in an expense, by category. Deliberately cautious: where
# VAT often isn't charged (or can't be reclaimed) the default is 0, so nothing is
# over-claimed; change it on the entry when a receipt shows VAT.
CATEGORY_VAT_DEFAULT = {
    'Shipping & delivery': 20, 'Utilities': 20, 'Software & subscriptions': 20,
    'Fuel & travel': 20, 'Marketing & advertising': 20, 'Office & supplies': 20,
    'Accountant & legal': 20, 'Repairs & maintenance': 20,
}
# Outside the scope of VAT entirely: left out of box 7 as HMRC asks
VAT_OUT_OF_SCOPE = {'Wages & salaries', 'VAT & HMRC', 'Drawings (owner)', 'Import duty & customs',
                    'Unrecorded costs (adjustment)'}


def _vat_choice_to_db(v):
    """Form value -> (vat_rate, vat_exclude). '' = default, 'none' = not a sale / no VAT."""
    v = (v or '').strip()
    if v == 'none':
        return None, 1
    try:
        return float(v), 0
    except ValueError:
        return None, 0


def _tx_vat_rate(t):
    """Effective VAT % included in a Finance entry, or None when it's outside VAT."""
    if t.get('vat_exclude'):
        return None
    if t.get('vat_rate') is not None:
        return float(t['vat_rate'])
    if t.get('type') == 'income':
        return 20.0
    if (t.get('category') or '') in VAT_OUT_OF_SCOPE:
        return None
    return float(CATEGORY_VAT_DEFAULT.get(t.get('category') or '', 0))


def _expense_categories(db):
    """Preset categories first, then any the user has typed in."""
    used = [r['category'] for r in db.execute(
        "SELECT DISTINCT category FROM transactions WHERE type='expense' AND COALESCE(category,'')<>'' ORDER BY 1").fetchall()]
    return EXPENSE_CATEGORIES + [c for c in used if c not in EXPENSE_CATEGORIES and c != 'Unrecorded costs (adjustment)']


def _clean_category(v):
    return ' '.join((v or '').split())[:60]


@app.route('/finance/<int:tid>/category', methods=['POST'])
@admin_required
def set_transaction_category(tid):
    cat = _clean_category(request.form.get('category'))
    with get_db() as db:
        t = db.execute('SELECT "desc", type FROM transactions WHERE id=%s', (tid,)).fetchone()
        n = 0
        if t and t['type'] == 'expense':
            db.execute("UPDATE transactions SET category=%s WHERE id=%s", (cat, tid))
            n = 1
            if cat and request.form.get('similar') and (t['desc'] or '').strip():
                n += len(db.execute("""UPDATE transactions SET category=%s
                    WHERE type='expense' AND COALESCE(category,'')='' AND id<>%s
                      AND LOWER(TRIM("desc"))=LOWER(TRIM(%s)) RETURNING id""", (cat, tid, t['desc'])).fetchall())
            db.commit()
    if n:
        flash(f'Set {n} expense{"s" if n != 1 else ""} to “{cat}”' if cat else 'Category cleared', 'success')
    return redirect(request.referrer or url_for('finance'))


# ── Recurring expenses ───────────────────────────────────────────────────────

_recurring_checked = {'ts': 0.0}


def _month_add(ym, n=1):
    y, m = int(ym[:4]), int(ym[5:7]) + n
    while m > 12: y, m = y + 1, m - 12
    while m < 1:  y, m = y - 1, m + 12
    return f'{y:04d}-{m:02d}'


def _post_recurring(db):
    """Post every monthly expense that has fallen due and isn't posted yet.
    A month is posted when its posting date (day_of_month, max 28) is on or
    after the start date, not after the end date, and not in the future.
    Each month is claimed with a conditional UPDATE before the insert, so two
    app processes can never post the same month twice. Returns entries posted."""
    today = date.today().isoformat()
    posted = 0
    for r in db.execute("SELECT * FROM recurring_expenses WHERE active=1").fetchall():
        start = (r['start_date'] or today)[:10]
        day = min(max(int(r['day_of_month'] or 1), 1), 28)
        last = r['last_posted'] or ''
        ym = _month_add(last, 1) if last else start[:7]
        while True:
            when = f'{ym}-{day:02d}'
            if when > today or (r['end_date'] and when > r['end_date']):
                break
            claimed = db.execute("""UPDATE recurring_expenses SET last_posted=%s
                                    WHERE id=%s AND COALESCE(last_posted,'')=%s RETURNING id""",
                                 (ym, r['id'], last)).fetchone()
            if not claimed:
                break                      # another process got here first
            if when >= start:              # a posting date before the start date is skipped
                db.execute("""INSERT INTO transactions(doc_date,type,method,"desc",amount,currency,contact_id,contact,ref_doc,category,recurring_id)
                              VALUES(%s,'expense',%s,%s,%s,'GBP',%s,%s,'',%s,%s)""",
                           (when, r['method'] or 'bank', r['desc'], r['amount'], r['contact_id'], r['contact'] or '',
                            r['category'] or '', r['id']))
                posted += 1
            last, ym = ym, _month_add(ym, 1)
    return posted


def _post_recurring_soon(db, every=900):
    """Throttled check used on page loads (at most every 15 min per process)."""
    if time.time() - _recurring_checked['ts'] < every:
        return 0
    _recurring_checked['ts'] = time.time()
    try:
        n = _post_recurring(db)
        if n:
            db.commit()
        return n
    except Exception as e:
        db.rollback()
        app.logger.error(f'_post_recurring: {e}')
        return 0


@app.route('/finance/recurring', methods=['GET', 'POST'])
@admin_required
def recurring_expenses():
    with get_db() as db:
        if request.method == 'POST':
            action = request.form.get('action', 'save')
            rid = request.form.get('id', type=int)
            if action in ('pause', 'resume') and rid:
                db.execute("UPDATE recurring_expenses SET active=%s WHERE id=%s", (1 if action == 'resume' else 0, rid))
                flash('Resumed' if action == 'resume' else 'Paused', 'success')
            elif action == 'delete' and rid:
                db.execute("DELETE FROM recurring_expenses WHERE id=%s", (rid,))
                flash('Recurring expense deleted (entries already in Finance are kept)', 'success')
            else:
                desc = (request.form.get('desc') or '').strip()
                try:
                    amount = round(float(request.form.get('amount') or 0), 2)
                    day = min(max(int(request.form.get('day_of_month') or 1), 1), 28)
                except ValueError:
                    amount, day = 0, 1
                start = (request.form.get('start_date') or date.today().isoformat())[:10]
                end = (request.form.get('end_date') or '')[:10]
                if not desc or amount <= 0:
                    flash('Enter a description and an amount', 'error')
                    return redirect(url_for('recurring_expenses'))
                contact_id = request.form.get('contact_id') or None
                contact = ''
                if contact_id:
                    c = db.execute("SELECT COALESCE(NULLIF(company,''), name) AS n FROM contacts WHERE id=%s", (contact_id,)).fetchone()
                    contact = c['n'] if c else ''
                vals = (desc, amount, _clean_category(request.form.get('category')), request.form.get('method', 'bank'),
                        contact_id, contact, day, start, end)
                if rid:
                    db.execute("""UPDATE recurring_expenses SET "desc"=%s, amount=%s, category=%s, method=%s, contact_id=%s,
                                  contact=%s, day_of_month=%s, start_date=%s, end_date=%s WHERE id=%s""", vals + (rid,))
                    flash('Recurring expense updated (applies to future months)', 'success')
                else:
                    db.execute("""INSERT INTO recurring_expenses("desc",amount,category,method,contact_id,contact,day_of_month,start_date,end_date)
                                  VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)""", vals)
                    flash('Recurring expense added', 'success')
            n = _post_recurring(db)
            db.commit()
            if n:
                flash(f'{n} entr{"y" if n == 1 else "ies"} posted to Finance', 'success')
            return redirect(url_for('recurring_expenses'))
        rows, posted_counts, contacts = db.batch(
            'SELECT * FROM recurring_expenses ORDER BY active DESC, LOWER("desc")',
            "SELECT recurring_id AS id, COUNT(*) AS n, SUM(amount::float8) AS s FROM transactions WHERE recurring_id IS NOT NULL GROUP BY 1",
            "SELECT id, COALESCE(NULLIF(company,''), name) AS label FROM contacts ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))")
        categories = _expense_categories(db)
    counts = {c['id']: c for c in posted_counts}
    today = date.today()
    for r in rows:
        day = min(max(int(r['day_of_month'] or 1), 1), 28)
        start = (r['start_date'] or today.isoformat())[:10]
        nxt = _month_add(r['last_posted'], 1) if r['last_posted'] else start[:7]
        if f"{nxt}-{day:02d}" < start:
            nxt = _month_add(nxt, 1)
        r['next'] = f"{nxt}-{day:02d}"
        if r['end_date'] and r['next'] > r['end_date']:
            r['next'] = ''
        r['posted_n'] = counts.get(r['id'], {}).get('n', 0)
        r['posted_sum'] = counts.get(r['id'], {}).get('s', 0) or 0
    monthly = sum(r['amount'] for r in rows if r['active'])
    edit = next((r for r in rows if r['id'] == request.args.get('edit', type=int)), None)
    return render_template('recurring_expenses.html', rows=rows, monthly=monthly, categories=categories,
                           contacts=contacts, edit=edit, today=today.isoformat())


# ── Linking Finance entries to invoices / purchases ──────────────────────────

def _sale_recompute_paid(db, sid):
    """paid = payments cover the invoice total (to the penny)."""
    r = db.execute("""SELECT s.total, COALESCE((SELECT SUM(amount::float8) FROM invoice_payments WHERE sale_id=s.id),0) AS paid
                      FROM sales s WHERE s.id=%s""", (sid,)).fetchone()
    if r:
        db.execute("UPDATE sales SET paid=%s WHERE id=%s", (1 if r['paid'] >= (r['total'] or 0) - 0.005 else 0, sid))


def _purchase_recompute_paid(db, num):
    r = db.execute("""SELECT p.id, p.total, COALESCE((SELECT SUM(amount::float8) FROM transactions t
                      WHERE t.type='expense' AND t.ref_doc=p.num),0) AS paid FROM purchases p WHERE p.num=%s""", (num,)).fetchone()
    if r:
        db.execute("UPDATE purchases SET paid=%s WHERE id=%s", (1 if r['paid'] >= (r['total'] or 0) - 0.005 else 0, r['id']))


def _tx_refresh_ref(db, tid):
    """Keep an income entry's reference in step with the invoices it's linked to."""
    nums = [r['num'] for r in db.execute("""SELECT DISTINCT s.num FROM invoice_payments ip JOIN sales s ON s.id=ip.sale_id
                                             WHERE ip.transaction_id=%s ORDER BY s.num""", (tid,)).fetchall()]
    db.execute("UPDATE transactions SET ref_doc=%s WHERE id=%s", (', '.join(nums)[:200], tid))


def _tx_allocated(db, tid):
    return db.execute("SELECT COALESCE(SUM(amount::float8),0) AS s FROM invoice_payments WHERE transaction_id=%s",
                      (tid,)).fetchone()['s']


def _link_income(db, t, sale_id, amount):
    """Attach `amount` of Finance income entry `t` to an invoice. Returns error text or None."""
    s = db.execute("""SELECT s.id, s.num, s.status, s.total, s.customer_id,
                             COALESCE(NULLIF(c.company,''), NULLIF(s.customer,''), c.name, '') AS who,
                             COALESCE((SELECT SUM(amount::float8) FROM invoice_payments WHERE sale_id=s.id),0) AS paid
                      FROM sales s LEFT JOIN contacts c ON c.id=s.customer_id WHERE s.id=%s""", (sale_id,)).fetchone()
    if not s or s['status'] == 'cancelled':
        return 'Invoice not found or cancelled'
    owed = round((s['total'] or 0) - s['paid'], 2)
    free = round(t['amount'] - _tx_allocated(db, t['id']), 2)
    amount = round(amount, 2)
    if amount <= 0:
        return None
    if amount > owed + 0.005:
        return f"{s['num']} only has £{owed:,.2f} outstanding"
    if amount > free + 0.005:
        return f"This entry only has £{free:,.2f} left to link"
    db.execute("""INSERT INTO invoice_payments(sale_id,payment_date,amount,method,notes,created_at,transaction_id,linked)
                  VALUES(%s,%s,%s,%s,%s,%s,%s,1)""",
               (s['id'], t['doc_date'], amount, t['method'] or 'bank', 'Linked from Finance',
                datetime.utcnow().isoformat(), t['id']))
    if not t['contact_id'] and s['customer_id']:
        db.execute("UPDATE transactions SET contact_id=%s, contact=%s WHERE id=%s", (s['customer_id'], s['who'], t['id']))
    _sale_recompute_paid(db, s['id'])
    _tx_refresh_ref(db, t['id'])
    return None


def _open_invoices(db, contact_id=None):
    rows = db.execute("""
        SELECT s.id, s.num, s.doc_date, s.total, s.customer_id,
               COALESCE(NULLIF(c.company,''), NULLIF(s.customer,''), c.name, '—') AS who,
               s.total - COALESCE((SELECT SUM(amount::float8) FROM invoice_payments WHERE sale_id=s.id),0) AS owed
        FROM sales s LEFT JOIN contacts c ON c.id=s.customer_id
        WHERE s.status='completed' AND s.archived=0
          AND s.total - COALESCE((SELECT SUM(amount::float8) FROM invoice_payments WHERE sale_id=s.id),0) >= 0.01
        ORDER BY (s.customer_id IS NOT DISTINCT FROM %s) DESC, s.doc_date, s.id""", (contact_id,)).fetchall()
    return [dict(r, mine=bool(contact_id and r['customer_id'] == contact_id)) for r in rows]


def _open_purchases(db, contact_id=None):
    rows = db.execute("""
        SELECT p.id, p.num, p.doc_date, p.total, p.supplier_id,
               COALESCE(NULLIF(c.company,''), NULLIF(p.supplier,''), c.name, '—') AS who,
               p.total - COALESCE((SELECT SUM(amount::float8) FROM transactions t WHERE t.type='expense' AND t.ref_doc=p.num),0) AS owed
        FROM purchases p LEFT JOIN contacts c ON c.id=p.supplier_id
        WHERE p.paid=0
          AND p.total - COALESCE((SELECT SUM(amount::float8) FROM transactions t WHERE t.type='expense' AND t.ref_doc=p.num),0) >= 0.01
        ORDER BY (p.supplier_id IS NOT DISTINCT FROM %s) DESC, p.doc_date, p.id""", (contact_id,)).fetchall()
    return [dict(r, mine=bool(contact_id and r['supplier_id'] == contact_id)) for r in rows]


def _unlinked_income(db, prefer_contact=None):
    """Income entries with money not yet attached to any invoice."""
    rows = db.execute("""
        SELECT t.*, t.amount - COALESCE(a.s, 0) AS free
        FROM transactions t
        LEFT JOIN (SELECT transaction_id, SUM(amount::float8) AS s FROM invoice_payments
                   WHERE transaction_id IS NOT NULL GROUP BY 1) a ON a.transaction_id = t.id
        WHERE t.type='income'
          AND t.amount - COALESCE(a.s, 0) >= 0.01
          AND (COALESCE(t.ref_doc,'') = '' OR a.s IS NOT NULL)
        ORDER BY (t.contact_id IS NOT DISTINCT FROM %s) DESC, t.doc_date DESC, t.id DESC
        LIMIT 40""", (prefer_contact,)).fetchall()
    return [dict(r, mine=bool(prefer_contact and r['contact_id'] == prefer_contact)) for r in rows]


@app.route('/finance/<int:tid>/link', methods=['GET', 'POST'])
@admin_required
def link_transaction(tid):
    with get_db() as db:
        t = db.execute("SELECT * FROM transactions WHERE id=%s", (tid,)).fetchone()
        if not t:
            flash('Transaction not found', 'error')
            return redirect(url_for('finance'))
        if request.method == 'POST':
            if t['type'] == 'income':
                errors, done = [], []
                for key, val in request.form.items():
                    if not key.startswith('alloc_') or not val.strip():
                        continue
                    try:
                        amt = float(val)
                    except ValueError:
                        continue
                    err = _link_income(db, t, int(key[6:]), amt)
                    if err:
                        errors.append(err)
                    elif amt > 0:
                        done.append(amt)
                if errors:
                    db.rollback()
                    flash('Nothing linked: ' + '; '.join(errors), 'error')
                    return redirect(url_for('link_transaction', tid=tid))
                db.commit()
                flash(f'Linked £{sum(done):,.2f} to {len(done)} invoice(s) — no extra bank entry created' if done
                      else 'Nothing to link', 'success' if done else 'error')
            else:
                pnum = request.form.get('purchase_num', '').strip()
                p = db.execute("SELECT num, supplier_id, supplier FROM purchases WHERE num=%s", (pnum,)).fetchone()
                if not p:
                    flash('Choose a purchase to link', 'error')
                    return redirect(url_for('link_transaction', tid=tid))
                db.execute("UPDATE transactions SET ref_doc=%s, category=COALESCE(NULLIF(category,''),'Stock purchases') WHERE id=%s", (p['num'], tid))
                if not t['contact_id'] and p['supplier_id']:
                    db.execute("UPDATE transactions SET contact_id=%s, contact=%s WHERE id=%s",
                               (p['supplier_id'], p['supplier'] or '', tid))
                _purchase_recompute_paid(db, p['num'])
                db.commit()
                flash(f"Linked to {p['num']}", 'success')
            return redirect(url_for('finance'))
        if t['type'] == 'income':
            allocations = db.execute("""SELECT ip.id, ip.amount, s.id AS sale_id, s.num FROM invoice_payments ip
                                        JOIN sales s ON s.id=ip.sale_id WHERE ip.transaction_id=%s ORDER BY ip.id""", (tid,)).fetchall()
            free = round(t['amount'] - sum(a['amount'] for a in allocations), 2)
            docs = _open_invoices(db, t['contact_id'])
        else:
            allocations = []
            free = t['amount']
            docs = _open_purchases(db, t['contact_id'])
    return render_template('finance_link.html', t=t, docs=docs, allocations=allocations, free=free)


@app.route('/finance/<int:tid>/unlink', methods=['POST'])
@admin_required
def unlink_transaction(tid):
    with get_db() as db:
        t = db.execute("SELECT * FROM transactions WHERE id=%s", (tid,)).fetchone()
        if not t:
            return redirect(url_for('finance'))
        if t['type'] == 'income':
            pid = request.form.get('payment_id', type=int)
            row = db.execute("DELETE FROM invoice_payments WHERE id=%s AND transaction_id=%s RETURNING sale_id",
                             (pid, tid)).fetchone()
            if row:
                _sale_recompute_paid(db, row['sale_id'])
                _tx_refresh_ref(db, tid)
        elif t['ref_doc']:
            num = t['ref_doc']
            db.execute("UPDATE transactions SET ref_doc='' WHERE id=%s", (tid,))
            _purchase_recompute_paid(db, num)
        db.commit()
    flash('Unlinked — the bank entry stays in Finance', 'success')
    return redirect(url_for('link_transaction', tid=tid))


@app.route('/sales/<int:sid>/link-transaction', methods=['POST'])
@admin_required
def link_sale_transaction(sid):
    tid = request.form.get('tid', type=int)
    amount = request.form.get('amount', type=float) or 0
    with get_db() as db:
        t = db.execute("SELECT * FROM transactions WHERE id=%s AND type='income'", (tid,)).fetchone()
        err = _link_income(db, t, sid, amount) if t else 'Bank entry not found'
        if err:
            db.rollback()
            flash(err, 'error')
        else:
            db.commit()
            flash(f'Linked £{amount:,.2f} from the bank entry of {fmt_dmy(t["doc_date"])} — no extra bank entry created', 'success')
    return redirect(url_for('view_sale', sid=sid))


@app.route('/purchases/<int:pid>/link-transaction', methods=['POST'])
@admin_required
def link_purchase_transaction(pid):
    tid = request.form.get('tid', type=int)
    with get_db() as db:
        p = db.execute("SELECT num, supplier_id, supplier FROM purchases WHERE id=%s", (pid,)).fetchone()
        t = db.execute("SELECT * FROM transactions WHERE id=%s AND type='expense' AND COALESCE(ref_doc,'')=''", (tid,)).fetchone()
        if p and t:
            db.execute("UPDATE transactions SET ref_doc=%s, category=COALESCE(NULLIF(category,''),'Stock purchases') WHERE id=%s", (p['num'], tid))
            if not t['contact_id'] and p['supplier_id']:
                db.execute("UPDATE transactions SET contact_id=%s, contact=%s WHERE id=%s", (p['supplier_id'], p['supplier'] or '', tid))
            _purchase_recompute_paid(db, p['num'])
            db.commit()
            flash(f"Linked the £{t['amount']:,.2f} bank entry to {p['num']}", 'success')
        else:
            flash('Bank entry not found or already linked', 'error')
    return redirect(url_for('view_purchase', pid=pid))


# ── Exchange Rates ────────────────────────────────────────────────────────────

# ── Discounts ─────────────────────────────────────────────────────────────────

@app.route('/discounts')
def discounts():
    with get_db() as db:
        rows = db.execute("SELECT * FROM discounts ORDER BY name").fetchall()
    return render_template('discounts.html', discounts=rows)


@app.route('/discounts/add', methods=['GET', 'POST'])
@admin_required
def add_discount():
    if request.method == 'POST':
        with get_db() as db:
            db.execute("INSERT INTO discounts(name,type,value,applies_to,active) VALUES(%s,%s,%s,%s,1)",
                (request.form['name'], request.form['type'], float(request.form['value']), request.form.get('applies_to','all')))
            db.commit()
        flash('Discount added', 'success')
        return redirect(url_for('discounts'))
    return render_template('discount_form.html', discount=None)


@app.route('/discounts/toggle/<int:did>', methods=['POST'])
@admin_required
def toggle_discount(did):
    with get_db() as db:
        db.execute("UPDATE discounts SET active=1-active WHERE id=%s", (did,))
        db.commit()
    return redirect(url_for('discounts'))


# ── Reports ───────────────────────────────────────────────────────────────────

@app.route('/reports')
def reports():
    return render_template('reports.html')


@app.route('/reports/sales')
def report_sales():
    date_from, date_to = request.args.get('from', ''), request.args.get('to', '')
    with get_db() as db:
        q = """SELECT s.num, s.doc_date, s.customer, si.product_id, si.qty, si.price, si.discount_pct,
               p.name as product_name, COALESCE(NULLIF(si.cost,0),p.cost,0) as cost FROM sales s
               JOIN sale_items si ON si.sale_id=s.id JOIN products p ON p.id=si.product_id
               WHERE s.status='completed'"""
        params = []
        if date_from: q += " AND s.doc_date>=%s"; params.append(date_from)
        if date_to: q += " AND s.doc_date<=%s"; params.append(date_to)
        rows = db.execute(q + " ORDER BY s.doc_date DESC", params).fetchall()
        by_product = {}
        for r in rows:
            pid = r['product_id']
            if pid not in by_product:
                by_product[pid] = {'name': r['product_name'], 'qty': 0, 'revenue': 0, 'cost': 0, 'profit': 0}
            rev = r['qty'] * r['price'] * (1 - r['discount_pct']/100)
            cost = r['qty'] * r['cost']
            by_product[pid]['qty'] += r['qty']
            by_product[pid]['revenue'] += rev
            by_product[pid]['cost'] += cost
            by_product[pid]['profit'] += rev - cost
        by_customer = {}
        for r in rows:
            c = r['customer']
            if c not in by_customer:
                by_customer[c] = {'revenue': 0, 'orders': set()}
            by_customer[c]['revenue'] += r['qty'] * r['price'] * (1 - r['discount_pct']/100)
            by_customer[c]['orders'].add(r['num'])
        for c in by_customer:
            by_customer[c]['orders'] = len(by_customer[c]['orders'])
        total_revenue = sum(v['revenue'] for v in by_product.values())
        total_profit = sum(v['profit'] for v in by_product.values())
    return render_template('report_sales.html',
        by_product=sorted(by_product.values(), key=lambda x: x['revenue'], reverse=True),
        by_customer=sorted(by_customer.items(), key=lambda x: x[1]['revenue'], reverse=True),
        total_revenue=total_revenue, total_profit=total_profit, date_from=date_from, date_to=date_to)


@app.route('/reports/stock')
def report_stock():
    cat_filter = request.args.get('category', '')
    with get_db() as db:
        prod_q = (("SELECT * FROM products WHERE category=%s ORDER BY name", (cat_filter,)) if cat_filter
                  else "SELECT * FROM products ORDER BY category, name")
        categories, products, warehouses, stock_rows, sold_rows = db.batch(
            "SELECT DISTINCT category FROM products WHERE category IS NOT NULL AND category != '' ORDER BY category",
            prod_q,
            "SELECT * FROM warehouses",
            "SELECT product_id, warehouse_id, qty FROM stock",
            "SELECT product_id, COALESCE(SUM(qty),0) AS s FROM sale_items GROUP BY product_id")
        categories = [r['category'] for r in categories]
        stock_map = {(r['product_id'], r['warehouse_id']): r['qty'] for r in stock_rows}
        sold_map = {r['product_id']: r['s'] for r in sold_rows}
        rows, total_value = [], 0
        for p in products:
            stock_by_wh, total = {}, 0
            for w in warehouses:
                q = stock_map.get((p['id'], w['id']), 0)
                stock_by_wh[w['id']] = q
                total += q
            value = total * (p['cost'] or 0)
            total_value += value
            sold = sold_map.get(p['id'], 0)
            rows.append({'product': p, 'stock': stock_by_wh, 'total': total, 'value': value, 'sold': sold})
    return render_template('report_stock.html', rows=rows, warehouses=warehouses,
                           total_value=total_value, categories=categories, cat_filter=cat_filter)


@app.route('/reports/stock-by-category')
def report_stock_by_category():
    with get_db() as db:
        warehouses = db.execute("SELECT * FROM warehouses ORDER BY name").fetchall()
        products   = db.execute("SELECT * FROM products ORDER BY category, subcategory, name").fetchall()
        stock_map = {(r['product_id'], r['warehouse_id']): r['qty']
                     for r in db.execute("SELECT product_id, warehouse_id, qty FROM stock").fetchall()}

        categories = {}
        grand_qty, grand_value = 0, 0

        for p in products:
            cat = p['category'] or 'Uncategorised'
            if cat not in categories:
                categories[cat] = {'products': [], 'total_qty': 0, 'total_value': 0}

            stock_by_wh, total_qty = {}, 0
            for w in warehouses:
                q = stock_map.get((p['id'], w['id']), 0)
                stock_by_wh[w['id']] = q
                total_qty += q

            value = total_qty * (p['cost'] or 0)
            categories[cat]['products'].append({
                'product': p, 'stock': stock_by_wh, 'total_qty': total_qty, 'value': value
            })
            categories[cat]['total_qty']   += total_qty
            categories[cat]['total_value'] += value
            grand_qty   += total_qty
            grand_value += value

    return render_template('report_stock_by_category.html',
                           categories=categories, warehouses=warehouses,
                           grand_qty=grand_qty, grand_value=grand_value)


@app.route('/reports/turnover')
def report_turnover():
    with get_db() as db:
        products = db.execute("SELECT * FROM products ORDER BY name").fetchall()
        in_map = {r['product_id']: r['s'] for r in db.execute(
            "SELECT product_id, COALESCE(SUM(qty),0) AS s FROM purchase_items GROUP BY product_id").fetchall()}
        out_map = {r['product_id']: r['s'] for r in db.execute(
            "SELECT product_id, COALESCE(SUM(qty),0) AS s FROM sale_items GROUP BY product_id").fetchall()}
        wo_map = {r['product_id']: r['s'] for r in db.execute(
            "SELECT product_id, COALESCE(SUM(qty),0) AS s FROM writeoff_items GROUP BY product_id").fetchall()}
        curr_map = {r['product_id']: r['s'] for r in db.execute(
            "SELECT product_id, COALESCE(SUM(qty),0) AS s FROM stock GROUP BY product_id").fetchall()}
        rows = []
        for p in products:
            in_qty = in_map.get(p['id'], 0)
            out_qty = out_map.get(p['id'], 0)
            wo_qty = wo_map.get(p['id'], 0)
            curr = curr_map.get(p['id'], 0)
            rows.append({'name': p['name'], 'sku': p['sku'], 'unit': p['unit'],
                         'in': in_qty, 'out': out_qty, 'writeoff': wo_qty, 'stock': curr,
                         'turnover': round(out_qty / max(curr, 1), 2)})
    return render_template('report_turnover.html', rows=rows)


@app.route('/reports/profit')
def report_profit():
    """Gross profit (net of line and invoice discounts, ex VAT) grouped by
    month, customer, product or invoice. Cost is the cost stored on the sale
    line, falling back to the product's current cost."""
    view = request.args.get('view', 'month')
    if view not in ('month', 'customer', 'product', 'invoice'):
        view = 'month'
    date_from = request.args.get('from', '')
    date_to = request.args.get('to', '')
    customer_filter = request.args.get('customer', '')
    where, params = "WHERE s.status='completed' AND s.archived=0", []
    if date_from: where += " AND s.doc_date>=%s"; params.append(date_from)
    if date_to:   where += " AND s.doc_date<=%s"; params.append(date_to)
    if customer_filter: where += " AND s.customer=%s"; params.append(customer_filter)
    line = """FROM sale_items si JOIN sales s ON s.id=si.sale_id JOIN products p ON p.id=si.product_id """ + where
    rev = "SUM(si.qty::float8 * si.price * (1 - COALESCE(si.discount_pct,0)/100.0) * (1 - COALESCE(s.discount,0)/100.0))"
    cost = "SUM(si.qty::float8 * COALESCE(NULLIF(si.cost,0), p.cost, 0))"
    group_sql = {
        'month':    ("to_char(s.doc_date::date, 'YYYY-MM') AS label, COUNT(DISTINCT s.id) AS n", "1", "1 DESC"),
        'customer': ("COALESCE(NULLIF(s.customer,''),'Walk-in') AS label, COUNT(DISTINCT s.id) AS n", "1", "revenue DESC"),
        'product':  ("p.name AS label, SUM(si.qty::float8) AS n, p.id AS pid", "p.id, p.name", "revenue DESC"),
        'invoice':  ("s.num AS label, s.doc_date, s.customer, s.id AS sid, 1 AS n", "s.id, s.num, s.doc_date, s.customer", "s.doc_date DESC, s.id DESC"),
    }[view]
    with get_db() as db:
        customers, rows = db.batch(
            """SELECT DISTINCT customer FROM sales WHERE status='completed' AND COALESCE(customer,'')<>'' ORDER BY customer""",
            (f"SELECT {group_sql[0]}, {rev} AS revenue, {cost} AS cost {line} GROUP BY {group_sql[1]} ORDER BY {group_sql[2]}", params))
    customers = [c['customer'] for c in customers]
    for r in rows:
        r['revenue'] = float(r['revenue'] or 0)
        r['cost'] = float(r['cost'] or 0)
        r['profit'] = r['revenue'] - r['cost']
        r['margin'] = (r['profit'] / r['revenue'] * 100) if r['revenue'] else 0
    total_rev = sum(r['revenue'] for r in rows)
    total_cost = sum(r['cost'] for r in rows)
    peak = max([abs(r['profit']) for r in rows] + [1])
    return render_template('report_profit.html', rows=rows, view=view, peak=peak,
        total_rev=total_rev, total_cost=total_cost, total_profit=total_rev - total_cost,
        date_from=date_from, date_to=date_to, customers=customers, customer_filter=customer_filter,
        periods=_finance_periods())


@app.route('/reports/receivables')
def report_receivables():
    today = date.today()
    with get_db() as db:
        sales = db.execute("""SELECT s.id, s.num, s.doc_date, s.due_date, s.customer, s.customer_id,
                   s.total - COALESCE((SELECT SUM(amount::float8) FROM invoice_payments ip WHERE ip.sale_id=s.id),0) AS total
            FROM sales s WHERE s.status='completed' AND s.paid=0 AND s.archived=0
              AND s.total - COALESCE((SELECT SUM(amount::float8) FROM invoice_payments ip WHERE ip.sale_id=s.id),0) >= 0.01
            ORDER BY COALESCE(NULLIF(s.due_date,''), s.doc_date)""").fetchall()
        rows = []
        buckets = {'current': 0, '30': 0, '60': 0, '90': 0, '90+': 0}
        for s in sales:
            try:   # days past the due date (not since the invoice date)
                d = datetime.strptime(s['due_date'] or s['doc_date'], '%Y-%m-%d').date()
                age = (today - d).days
            except Exception:
                age = 0
            if   age <=  0: bucket = 'current'
            elif age <= 30: bucket = '30'
            elif age <= 60: bucket = '60'
            elif age <= 90: bucket = '90'
            else:           bucket = '90+'
            buckets[bucket] += s['total']
            rows.append({'sale': dict(s), 'age': age, 'bucket': bucket})
        total = sum(s['total'] for s in sales)

        # ── DSO / DPO (average receivable & payable days) ──────────────────
        # Trailing-12-month convention:
        #   DSO = AR / sales(12m)      × 365   (how long, on average, to collect)
        #   DPO = AP / purchases(12m)  × 365   (how long, on average, we take to pay)
        cutoff = (today - timedelta(days=365)).strftime('%Y-%m-%d')
        sales_12m = db.execute(
            "SELECT COALESCE(SUM(total),0) AS t FROM sales "
            "WHERE status='completed' AND archived=0 AND doc_date>=%s", (cutoff,)
        ).fetchone()['t'] or 0
        purch_12m = db.execute(
            "SELECT COALESCE(SUM(total),0) AS t FROM purchases WHERE doc_date>=%s", (cutoff,)
        ).fetchone()['t'] or 0
        ap_total = db.execute(
            "SELECT COALESCE(SUM(total),0) AS t FROM purchases WHERE paid=0"
        ).fetchone()['t'] or 0

        dso = (total    / sales_12m * 365) if sales_12m else 0
        dpo = (ap_total / purch_12m * 365) if purch_12m else 0
    return render_template('report_receivables.html', rows=rows, buckets=buckets, total=total,
                           dso=dso, dpo=dpo, ap_total=ap_total,
                           sales_12m=sales_12m, purch_12m=purch_12m)


@app.route('/reports/cashflow')
def report_cashflow():
    date_from = request.args.get('from', '')
    date_to   = request.args.get('to', '')
    with get_db() as db:
        q = "SELECT doc_date, type, amount FROM transactions WHERE 1=1"
        params = []
        if date_from: q += " AND doc_date>=%s"; params.append(date_from)
        if date_to:   q += " AND doc_date<=%s"; params.append(date_to)
        rows = db.execute(q + " ORDER BY doc_date", params).fetchall()
        by_month = {}
        for r in rows:
            month = r['doc_date'][:7] if r['doc_date'] else ''
            if month not in by_month:
                by_month[month] = {'income': 0, 'expense': 0}
            by_month[month][r['type']] = by_month[month].get(r['type'], 0) + r['amount']
        months = sorted(by_month.items(), reverse=True)
        total_income  = sum(m['income']  for _, m in months)
        total_expense = sum(m['expense'] for _, m in months)
    return render_template('report_cashflow.html', months=months,
        total_income=total_income, total_expense=total_expense,
        date_from=date_from, date_to=date_to)


def _reorder_rows(db):
    """Products at or below their minimum stock, with the supplier they were
    last bought from and a suggested order (top up to twice the minimum,
    rounded up to whole cartons)."""
    import math
    rows = db.execute("""
        WITH st AS (SELECT product_id, SUM(qty::float8) AS q FROM stock GROUP BY product_id),
             last_sup AS (
                SELECT DISTINCT ON (pi.product_id) pi.product_id, pu.supplier_id,
                       COALESCE(NULLIF(c.company,''), NULLIF(pu.supplier,''), c.name) AS supplier, pu.doc_date
                FROM purchase_items pi JOIN purchases pu ON pu.id = pi.purchase_id
                LEFT JOIN contacts c ON c.id = pu.supplier_id
                ORDER BY pi.product_id, pu.doc_date DESC, pu.id DESC)
        SELECT p.id, p.name, p.sku, p.article, p.category, p.photo, p.cbm, p.carton_qty, p.min_stock,
               COALESCE(st.q, 0) AS stock, ls.supplier_id, ls.supplier, ls.doc_date AS last_bought
        FROM products p
        LEFT JOIN st ON st.product_id = p.id
        LEFT JOIN last_sup ls ON ls.product_id = p.id
        WHERE p.min_stock > 0 AND COALESCE(st.q, 0) <= p.min_stock
        ORDER BY LOWER(COALESCE(ls.supplier, 'zzz')), LOWER(p.name)""").fetchall()
    out = []
    for r in rows:
        need = max(r['min_stock'] * 2 - r['stock'], r['min_stock'] - r['stock'], 1)
        per = r['carton_qty'] or 0
        ctns = math.ceil(need / per) if per > 0 else 0
        out.append(dict(r, need=need, ctns=ctns, pcs=(ctns * per) if per > 0 else math.ceil(need),
                        shortage=max(0, r['min_stock'] - r['stock'])))
    return out


@app.route('/reports/low-stock')
def report_low_stock():
    with get_db() as db:
        rows = _reorder_rows(db)
    groups = {}
    for r in rows:
        key = r['supplier_id'] or 0
        g = groups.setdefault(key, {'supplier_id': r['supplier_id'], 'supplier': r['supplier'] or 'No supplier yet', 'rows': []})
        g['rows'].append(r)
    groups = sorted(groups.values(), key=lambda g: (g['supplier_id'] is None, g['supplier'].lower()))
    return render_template('report_low_stock.html', rows=rows, groups=groups)


@app.route('/reports/low-stock/order', methods=['POST'])
@admin_required
def reorder_create_order():
    """One click: turn the ticked low-stock lines for a supplier into a draft supplier order."""
    supplier_id = request.form.get('supplier_id', type=int)
    picked = [int(x) for x in request.form.getlist('pid') if x.isdigit()]
    if not picked:
        flash('Tick at least one product to order', 'error')
        return redirect(url_for('report_low_stock'))
    with get_db() as db:
        prods = {r['id']: r for r in db.execute(
            "SELECT id, name, sku, article, photo, cbm, carton_qty FROM products WHERE id = ANY(%s)", (picked,)).fetchall()}
        sup = db.execute("SELECT id, COALESCE(NULLIF(company,''), name) AS label FROM contacts WHERE id=%s",
                         (supplier_id,)).fetchone() if supplier_id else None
        num = next_num('SO', 'supplier_orders')
        oid = db.execute("""INSERT INTO supplier_orders(num,doc_date,supplier,supplier_id,notes,status)
                            VALUES(%s,%s,%s,%s,%s,'draft') RETURNING id""",
                         (num, date.today().isoformat(), sup['label'] if sup else '', sup['id'] if sup else None,
                          'Created from the low-stock reorder list')).fetchone()['id']
        for pid in picked:
            p = prods.get(pid)
            if not p:
                continue
            try:
                ctns = float(request.form.get(f'ctns_{pid}') or 0)
            except ValueError:
                ctns = 0
            per = p['carton_qty'] or 0
            if ctns <= 0 and per <= 0:          # no carton size: order in pieces, stored as 1 "carton" of N pcs
                try:
                    pcs = float(request.form.get(f'pcs_{pid}') or 0)
                except ValueError:
                    pcs = 0
                ctns, per = (1, pcs) if pcs > 0 else (0, 0)
            db.execute("""INSERT INTO supplier_order_items(order_id,name,article,photo,cbm,ctns,pcs_per_ctn)
                          VALUES(%s,%s,%s,%s,%s,%s,%s)""",
                       (oid, p['name'], p['article'] or p['sku'] or '', p['photo'] or '', p['cbm'] or 0, ctns, per))
        db.commit()
    flash(f'Draft order {num} created with {len(picked)} product(s). Check quantities, then send it to the supplier.', 'success')
    return redirect(url_for('view_supplier_order', oid=oid))


@app.route('/reports/top-customers')
def report_top_customers():
    date_from = request.args.get('from', '')
    date_to   = request.args.get('to', '')
    with get_db() as db:
        q = """SELECT s.id, s.customer, s.total, s.paid,
               COALESCE(SUM(si.qty*si.price*(1-si.discount_pct/100)), 0) as gross_revenue,
               COALESCE(SUM(si.qty*COALESCE(NULLIF(si.cost,0),p.cost,0)), 0) as cogs
               FROM sales s
               LEFT JOIN sale_items si ON si.sale_id=s.id
               LEFT JOIN products p ON p.id=si.product_id
               WHERE s.status='completed' AND s.archived=0"""
        params = []
        if date_from: q += " AND s.doc_date>=%s"; params.append(date_from)
        if date_to:   q += " AND s.doc_date<=%s"; params.append(date_to)
        q += " GROUP BY s.id, s.customer, s.total, s.paid"
        rows = db.execute(q, params).fetchall()
        agg = {}
        for r in rows:
            c = r['customer'] or 'Unknown'
            if c not in agg:
                agg[c] = {'name': c, 'orders': 0, 'revenue': 0, 'cost': 0, 'profit': 0, 'paid': 0, 'unpaid': 0}
            agg[c]['orders']  += 1
            agg[c]['revenue'] += r['total']
            agg[c]['cost']    += r['cogs']
            agg[c]['profit']  += r['gross_revenue'] - r['cogs']
            if r['paid']: agg[c]['paid']   += r['total']
            else:         agg[c]['unpaid'] += r['total']
        for c in agg.values():
            c['margin_pct'] = (c['profit'] / c['revenue'] * 100) if c['revenue'] else 0
        customers     = sorted(agg.values(), key=lambda x: x['revenue'], reverse=True)
        total_revenue = sum(c['revenue'] for c in customers)
        total_cost    = sum(c['cost']    for c in customers)
        total_profit  = sum(c['profit']  for c in customers)
    return render_template('report_top_customers.html', customers=customers,
        total_revenue=total_revenue, total_cost=total_cost, total_profit=total_profit,
        date_from=date_from, date_to=date_to)


UK_COUNTRY_NAMES = {'', 'united kingdom', 'uk', 'gb', 'great britain', 'england', 'scotland', 'wales',
                    'northern ireland', 'britain'}


def _is_uk(country):
    """Blank counts as UK (most contacts); anything else is an overseas supplier."""
    return (country or '').strip().lower() in UK_COUNTRY_NAMES


app.jinja_env.globals['is_uk'] = _is_uk


@app.route('/reports/vat/import', methods=['POST'])
@admin_required
def save_import_vat():
    f, t = request.form.get('from', ''), request.form.get('to', '')
    try:
        c79 = round(float(request.form.get('c79') or 0), 2)
        pva = round(float(request.form.get('pva') or 0), 2)
    except ValueError:
        flash('Enter amounts as numbers', 'error')
        return redirect(request.referrer or url_for('report_vat'))
    with get_db() as db:
        db.execute("""INSERT INTO vat_import(date_from,date_to,c79,pva) VALUES(%s,%s,%s,%s)
                      ON CONFLICT (date_from,date_to) DO UPDATE SET c79=EXCLUDED.c79, pva=EXCLUDED.pva""", (f, t, c79, pva))
        db.commit()
    flash('Import VAT saved for this period', 'success')
    return redirect(request.referrer or url_for('report_vat'))


def _vat_quarters(end_month, count=8):
    """Most recent `count` VAT quarters as (label, start, end, key) given the
    month (1-3) the stagger's quarters end in: 3 = Mar/Jun/Sep/Dec."""
    t = date.today()
    ends = sorted({((end_month - 1 + 3 * k) % 12) + 1 for k in range(4)})
    y, m = t.year, t.month
    while m not in ends:          # current (open) quarter ends at the next stagger month
        m += 1
        if m > 12:
            m, y = 1, y + 1
    out = []
    for _ in range(count):
        end = (date(y + (m // 12), (m % 12) + 1, 1) - timedelta(days=1))
        sm, sy = m - 2, y
        if sm < 1:
            sm, sy = sm + 12, y - 1
        start = date(sy, sm, 1)
        out.append((f"{start.strftime('%b %Y')} – {end.strftime('%b %Y')}", start.isoformat(), end.isoformat(),
                    end.strftime('%Y-%m')))
        m -= 3
        if m < 1:
            m, y = m + 12, y - 1
    return out


@app.route('/reports/vat')
def report_vat():
    st = get_settings()
    try:
        end_month = int(st.get('vat_quarter_end') or 3)
    except ValueError:
        end_month = 3
    quarters = _vat_quarters(end_month)
    qkey = request.args.get('q', '')
    date_from = request.args.get('from', '')
    date_to = request.args.get('to', '')
    if not (date_from and date_to):
        # default to the last completed quarter (the one you'd be filing now)
        chosen = next((q for q in quarters if q[3] == qkey), quarters[1] if not qkey else quarters[0])
        _, date_from, date_to, qkey = chosen
    else:
        qkey = ''
    rng = (date_from, date_to)
    with get_db() as db:
        sales, credits, purchases = db.batch(
            ("""SELECT id, num, doc_date, customer, total::float8 AS gross, tax_amount::float8 AS vat
                FROM sales WHERE status='completed' AND archived=0 AND doc_date BETWEEN %s AND %s
                ORDER BY doc_date, id""", list(rng)),
            ("""SELECT id, num, doc_date, customer, total::float8 AS gross, COALESCE(tax_amount,0)::float8 AS vat
                FROM credit_notes WHERE status <> 'draft' AND doc_date BETWEEN %s AND %s ORDER BY doc_date, id""", list(rng)),
            ("""SELECT p.id, p.num, p.doc_date, p.supplier, p.currency, p.total::float8 AS gross,
                       COALESCE(p.tax_amount,0)::float8 AS vat, COALESCE(c.country,'') AS country
                FROM purchases p LEFT JOIN contacts c ON c.id = p.supplier_id
                WHERE p.doc_date BETWEEN %s AND %s ORDER BY p.doc_date, p.id""", list(rng)))
        imp = db.execute("SELECT c79::float8 AS c79, pva::float8 AS pva FROM vat_import WHERE date_from=%s AND date_to=%s",
                         rng).fetchone() or {'c79': 0.0, 'pva': 0.0}
        fin = db.execute("""
            SELECT t.id, t.doc_date, t.type, t."desc", t.contact, t.category, t.ref_doc, t.vat_rate, t.vat_exclude,
                   t.amount::float8 AS amount, COALESCE(a.s, 0) AS linked
            FROM transactions t
            LEFT JOIN (SELECT transaction_id, SUM(amount::float8) s FROM invoice_payments
                       WHERE transaction_id IS NOT NULL GROUP BY 1) a ON a.transaction_id = t.id
            WHERE t.doc_date BETWEEN %s AND %s ORDER BY t.doc_date, t.id""", rng).fetchall()
    # Finance entries that belong on the VAT return:
    #  - income not attached to an invoice (sales made without an invoice). Money
    #    linked to invoices is already counted through the invoice itself.
    #  - expenses not attached to a purchase document (purchases count separately).
    fin_sales, fin_costs = [], []
    for t in fin:
        t = dict(t)
        rate = _tx_vat_rate(t)
        if t['type'] == 'income':
            gross = (t['amount'] - t['linked']) if (t['linked'] or not (t['ref_doc'] or '').strip()) else 0
            if gross < 0.005 or rate is None:
                continue
        else:
            if (t['ref_doc'] or '').strip():
                continue
            gross = t['amount']
            if (t['category'] or '') in VAT_OUT_OF_SCOPE or t.get('vat_exclude'):
                continue
            rate = rate or 0.0
        vat = round(gross * rate / (100 + rate), 2)
        t.update(gross=gross, vat=vat, rate=rate)
        (fin_sales if t['type'] == 'income' else fin_costs).append(t)
    # Overseas suppliers don't charge UK VAT: whatever their document says, it
    # isn't reclaimable. Import VAT comes in separately (C79 / postponed).
    bad_import_vat = 0.0
    for r in purchases:
        r['overseas'] = not _is_uk(r.get('country'))
        if r['overseas'] and (r['vat'] or 0) > 0.005:
            bad_import_vat += r['vat']
            r['net_override'] = r['gross'] - r['vat']    # goods value; the "VAT" wasn't paid to the supplier
            r['vat'] = 0.0
            r['gross'] = r['net_override']
    out_vat = (sum(r['vat'] or 0 for r in sales) - sum(r['vat'] or 0 for r in credits) + sum(t['vat'] for t in fin_sales)
               + (imp['pva'] or 0))
    out_net = (sum((r['gross'] or 0) - (r['vat'] or 0) for r in sales) - sum((r['gross'] or 0) - (r['vat'] or 0) for r in credits)
               + sum(t['gross'] - t['vat'] for t in fin_sales))
    in_vat = sum(r['vat'] or 0 for r in purchases) + sum(t['vat'] for t in fin_costs) + (imp['c79'] or 0) + (imp['pva'] or 0)
    in_net = sum((r['gross'] or 0) - (r['vat'] or 0) for r in purchases) + sum(t['gross'] - t['vat'] for t in fin_costs)
    boxes = {
        1: round(out_vat, 2), 2: 0.0, 3: round(out_vat, 2), 4: round(in_vat, 2),
        5: round(out_vat - in_vat, 2),
        6: round(out_net), 7: round(in_net), 8: 0, 9: 0,   # HMRC wants whole pounds in boxes 6-9
    }
    foreign = [p for p in purchases if (p.get('currency') or 'GBP') != 'GBP']
    return render_template('report_vat.html', boxes=boxes, sales=sales, credits=credits, purchases=purchases,
                           fin_sales=fin_sales, fin_costs=fin_costs, imp=imp, bad_import_vat=bad_import_vat,
                           quarters=quarters, qkey=qkey, date_from=date_from, date_to=date_to, foreign=foreign)


# ── Credit Notes ──────────────────────────────────────────────────────────────

@app.route('/credit-notes')
def credit_notes():
    with get_db() as db:
        rows = db.execute("""
            SELECT cn.*, wh.name as wh_name
            FROM credit_notes cn
            LEFT JOIN warehouses wh ON wh.id = cn.warehouse_id
            ORDER BY cn.doc_date DESC, cn.id DESC
        """).fetchall()
    return render_template('credit_notes.html', notes=rows)


@app.route('/credit-notes/add', methods=['GET', 'POST'])
@admin_required
def add_credit_note():
    with get_db() as db:
        customers = db.execute("SELECT * FROM contacts WHERE type='customer' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()
        warehouses = db.execute("SELECT * FROM warehouses").fetchall()
        products = [dict(r) for r in db.execute("SELECT * FROM products ORDER BY name").fetchall()]
        sale_id = request.args.get('sale_id', type=int)
        prefill_sale = None
        prefill_items = []
        if sale_id:
            prefill_sale = db.execute("SELECT * FROM sales WHERE id=%s", (sale_id,)).fetchone()
            prefill_items = db.execute(
                "SELECT si.*, p.name as product_name, p.unit FROM sale_items si JOIN products p ON p.id=si.product_id WHERE si.sale_id=%s",
                (sale_id,)).fetchall()
        if request.method == 'POST':
            pids   = request.form.getlist('product_id[]')
            qtys   = request.form.getlist('qty[]')
            prices = request.form.getlist('price[]')
            items_data = [(int(p), float(q), float(pr)) for p, q, pr in zip(pids, qtys, prices) if p and float(q) > 0]
            subtotal = sum(q * pr for _, q, pr in items_data)
            tax_pct = float(request.form.get('tax_pct') or 0)
            tax_amount = subtotal * tax_pct / 100
            total = subtotal + tax_amount
            num = next_num('CN', 'credit_notes')
            wid = request.form.get('warehouse_id') or None
            customer_id = request.form.get('customer_id') or None
            cur = db.execute(
                "INSERT INTO credit_notes(num,doc_date,sale_id,customer,customer_id,warehouse_id,total,tax_pct,tax_amount,status,notes,created_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,'draft',%s,%s) RETURNING id",
                (num, request.form['doc_date'],
                 request.form.get('sale_id') or None,
                 request.form['customer'], customer_id, wid, total, tax_pct, tax_amount,
                 request.form.get('notes', ''),
                 datetime.utcnow().isoformat()))
            cn_id = cur.fetchone()['id']
            for pid, qty, price in items_data:
                pname = db.execute("SELECT name FROM products WHERE id=%s", (pid,)).fetchone()['name']
                db.execute("INSERT INTO credit_note_items(credit_note_id,product_id,qty,price,product_name) VALUES(%s,%s,%s,%s,%s)",
                           (cn_id, pid, qty, price, pname))
            db.commit()
            flash(f'Credit note {num} created', 'success')
            return redirect(url_for('view_credit_note', cnid=cn_id))
    return render_template('credit_note_form.html',
        customers=customers, warehouses=warehouses, products=products,
        today=date.today().isoformat(), prefill_sale=prefill_sale, prefill_items=prefill_items)


@app.route('/credit-notes/<int:cnid>')
def view_credit_note(cnid):
    with get_db() as db:
        cn = db.execute("""
            SELECT cn.*, wh.name as wh_name
            FROM credit_notes cn LEFT JOIN warehouses wh ON wh.id=cn.warehouse_id
            WHERE cn.id=%s""", (cnid,)).fetchone()
        items = db.execute("""
            SELECT cni.*, p.unit
            FROM credit_note_items cni
            LEFT JOIN products p ON p.id=cni.product_id
            WHERE cni.credit_note_id=%s""", (cnid,)).fetchall()
    return render_template('credit_note_view.html', cn=cn, items=items, co=get_settings())


@app.route('/credit-notes/<int:cnid>/export/pdf')
def export_credit_note_pdf(cnid):
    with get_db() as db:
        cn = dict(db.execute("SELECT * FROM credit_notes WHERE id=%s", (cnid,)).fetchone())
        items = [dict(r) for r in db.execute(
            "SELECT cni.*, p.unit FROM credit_note_items cni LEFT JOIN products p ON p.id=cni.product_id WHERE cni.credit_note_id=%s",
            (cnid,)).fetchall()]
        customer = None
        if cn.get('customer_id'):
            row = db.execute("SELECT * FROM contacts WHERE id=%s", (cn['customer_id'],)).fetchone()
            if row:
                customer = dict(row)
    company = get_settings()
    return send_file(io.BytesIO(generate_invoice_pdf(cn, items, customer, company, doc_title='CREDIT NOTE')),
                      mimetype='application/pdf', download_name=f"CreditNote-{cn['num']}.pdf", as_attachment=True)


@app.route('/credit-notes/<int:cnid>/apply', methods=['POST'])
@admin_required
def apply_credit_note(cnid):
    with get_db() as db:
        cn = db.execute("SELECT * FROM credit_notes WHERE id=%s", (cnid,)).fetchone()
        if cn['status'] == 'applied':
            flash('Credit note already applied', 'error')
            return redirect(url_for('view_credit_note', cnid=cnid))
        items = db.execute("SELECT * FROM credit_note_items WHERE credit_note_id=%s", (cnid,)).fetchall()
        if cn['warehouse_id']:
            for item in items:
                db.execute("INSERT INTO stock(product_id,warehouse_id,qty) VALUES(%s,%s,%s) ON CONFLICT(product_id,warehouse_id) DO UPDATE SET qty=stock.qty+excluded.qty",
                           (item['product_id'], cn['warehouse_id'], item['qty']))
        if cn['customer_id']:
            db.execute("UPDATE contacts SET balance=balance-%s WHERE id=%s", (cn['total'], cn['customer_id']))
        db.execute("UPDATE credit_notes SET status='applied' WHERE id=%s", (cnid,))
        db.commit()
    flash('Credit note applied — stock restored and customer balance updated', 'success')
    return redirect(url_for('view_credit_note', cnid=cnid))


@app.route('/credit-notes/<int:cnid>/delete', methods=['POST'])
@superadmin_required
def delete_credit_note(cnid):
    with get_db() as db:
        cn = db.execute("SELECT * FROM credit_notes WHERE id=%s", (cnid,)).fetchone()
        if cn['status'] == 'applied':
            flash('Cannot delete an applied credit note', 'error')
            return redirect(url_for('view_credit_note', cnid=cnid))
        db.execute("DELETE FROM credit_note_items WHERE credit_note_id=%s", (cnid,))
        db.execute("DELETE FROM credit_notes WHERE id=%s", (cnid,))
        db.commit()
    flash('Credit note deleted', 'success')
    return redirect(url_for('credit_notes'))


# ── Debit Notes ───────────────────────────────────────────────────────────────

@app.route('/debit-notes')
def debit_notes():
    with get_db() as db:
        rows = db.execute("""
            SELECT dn.*, wh.name as wh_name
            FROM debit_notes dn
            LEFT JOIN warehouses wh ON wh.id = dn.warehouse_id
            ORDER BY dn.doc_date DESC, dn.id DESC
        """).fetchall()
    return render_template('debit_notes.html', notes=rows)


@app.route('/debit-notes/add', methods=['GET', 'POST'])
@admin_required
def add_debit_note():
    with get_db() as db:
        suppliers = db.execute("SELECT * FROM contacts WHERE type='supplier' ORDER BY LOWER(COALESCE(NULLIF(TRIM(company),''), name))").fetchall()
        warehouses = db.execute("SELECT * FROM warehouses").fetchall()
        products = [dict(r) for r in db.execute("SELECT * FROM products ORDER BY name").fetchall()]
        purchase_id = request.args.get('purchase_id', type=int)
        prefill_purchase = None
        prefill_items = []
        if purchase_id:
            prefill_purchase = db.execute("SELECT * FROM purchases WHERE id=%s", (purchase_id,)).fetchone()
            prefill_items = db.execute(
                "SELECT pi.*, p.name as product_name, p.unit FROM purchase_items pi JOIN products p ON p.id=pi.product_id WHERE pi.purchase_id=%s",
                (purchase_id,)).fetchall()
        if request.method == 'POST':
            pids   = request.form.getlist('product_id[]')
            qtys   = request.form.getlist('qty[]')
            prices = request.form.getlist('price[]')
            items_data = [(int(p), float(q), float(pr)) for p, q, pr in zip(pids, qtys, prices) if p and float(q) > 0]
            total = sum(q * pr for _, q, pr in items_data)
            num = next_num('DN', 'debit_notes')
            wid = request.form.get('warehouse_id') or None
            supplier_id = request.form.get('supplier_id') or None
            cur = db.execute(
                "INSERT INTO debit_notes(num,doc_date,purchase_id,supplier,supplier_id,warehouse_id,total,status,notes,created_at) VALUES(%s,%s,%s,%s,%s,%s,%s,'draft',%s,%s) RETURNING id",
                (num, request.form['doc_date'],
                 request.form.get('purchase_id') or None,
                 request.form['supplier'], supplier_id, wid, total,
                 request.form.get('notes', ''),
                 datetime.utcnow().isoformat()))
            dn_id = cur.fetchone()['id']
            for pid, qty, price in items_data:
                pname = db.execute("SELECT name FROM products WHERE id=%s", (pid,)).fetchone()['name']
                db.execute("INSERT INTO debit_note_items(debit_note_id,product_id,qty,price,product_name) VALUES(%s,%s,%s,%s,%s)",
                           (dn_id, pid, qty, price, pname))
            db.commit()
            flash(f'Debit note {num} created', 'success')
            return redirect(url_for('view_debit_note', dnid=dn_id))
    return render_template('debit_note_form.html',
        suppliers=suppliers, warehouses=warehouses, products=products,
        today=date.today().isoformat(), prefill_purchase=prefill_purchase, prefill_items=prefill_items)


@app.route('/debit-notes/<int:dnid>')
def view_debit_note(dnid):
    with get_db() as db:
        dn = db.execute("""
            SELECT dn.*, wh.name as wh_name
            FROM debit_notes dn LEFT JOIN warehouses wh ON wh.id=dn.warehouse_id
            WHERE dn.id=%s""", (dnid,)).fetchone()
        items = db.execute("""
            SELECT dni.*, p.unit
            FROM debit_note_items dni
            LEFT JOIN products p ON p.id=dni.product_id
            WHERE dni.debit_note_id=%s""", (dnid,)).fetchall()
    return render_template('debit_note_view.html', dn=dn, items=items)


@app.route('/debit-notes/<int:dnid>/apply', methods=['POST'])
@admin_required
def apply_debit_note(dnid):
    with get_db() as db:
        dn = db.execute("SELECT * FROM debit_notes WHERE id=%s", (dnid,)).fetchone()
        if dn['status'] == 'applied':
            flash('Debit note already applied', 'error')
            return redirect(url_for('view_debit_note', dnid=dnid))
        items = db.execute("SELECT * FROM debit_note_items WHERE debit_note_id=%s", (dnid,)).fetchall()
        if dn['warehouse_id']:
            for item in items:
                db.execute("UPDATE stock SET qty=qty-%s WHERE product_id=%s AND warehouse_id=%s",
                           (item['qty'], item['product_id'], dn['warehouse_id']))
        if dn['supplier_id']:
            db.execute("UPDATE contacts SET balance=balance+%s WHERE id=%s", (dn['total'], dn['supplier_id']))
        db.execute("UPDATE debit_notes SET status='applied' WHERE id=%s", (dnid,))
        db.commit()
    flash('Debit note applied — stock removed and supplier balance updated', 'success')
    return redirect(url_for('view_debit_note', dnid=dnid))


@app.route('/debit-notes/<int:dnid>/delete', methods=['POST'])
@superadmin_required
def delete_debit_note(dnid):
    with get_db() as db:
        dn = db.execute("SELECT * FROM debit_notes WHERE id=%s", (dnid,)).fetchone()
        if dn['status'] == 'applied':
            flash('Cannot delete an applied debit note', 'error')
            return redirect(url_for('view_debit_note', dnid=dnid))
        db.execute("DELETE FROM debit_note_items WHERE debit_note_id=%s", (dnid,))
        db.execute("DELETE FROM debit_notes WHERE id=%s", (dnid,))
        db.commit()
    flash('Debit note deleted', 'success')
    return redirect(url_for('debit_notes'))


# ── Stock Movement History ────────────────────────────────────────────────────

@app.route('/products/<int:pid>/movements')
def stock_movements(pid):
    with get_db() as db:
        product = db.execute("SELECT * FROM products WHERE id=%s", (pid,)).fetchone()
        warehouses = db.execute("SELECT * FROM warehouses").fetchall()
        wh_filter = request.args.get('wh', type=int)

        wh_cond = f"AND t.warehouse_id={wh_filter}" if wh_filter else ""
        wh_cond_from = f"AND t.from_wh_id={wh_filter}" if wh_filter else ""
        wh_cond_to = f"AND t.to_wh_id={wh_filter}" if wh_filter else ""

        movements = db.execute(f"""
            SELECT 'Purchase' as doc_type, pur.num as doc_ref, pur.doc_date,
                   pur.warehouse_id, wh.name as wh_name, pi.qty as qty_change, pur.supplier as counterpart
            FROM purchase_items pi
            JOIN purchases pur ON pur.id=pi.purchase_id
            JOIN warehouses wh ON wh.id=pur.warehouse_id
            WHERE pi.product_id=%s {wh_cond.replace('t.','pur.')}

            UNION ALL

            SELECT 'Sale', s.num, s.doc_date,
                   si.warehouse_id, wh.name, -si.qty, s.customer
            FROM sale_items si
            JOIN sales s ON s.id=si.sale_id
            JOIN warehouses wh ON wh.id=si.warehouse_id
            WHERE si.product_id=%s AND s.status NOT IN ('cancelled') {wh_cond.replace('t.','si.')}

            UNION ALL

            SELECT 'Write-off', wo.num, wo.doc_date,
                   wo.warehouse_id, wh.name, -wi.qty, wo.reason
            FROM writeoff_items wi
            JOIN writeoffs wo ON wo.id=wi.writeoff_id
            JOIN warehouses wh ON wh.id=wo.warehouse_id
            WHERE wi.product_id=%s {wh_cond.replace('t.','wo.')}

            UNION ALL

            SELECT 'Transfer (out)', 'TRF-'||CAST(t.id AS TEXT), t.doc_date,
                   t.from_wh_id, wh.name, -t.qty, 'To: '||(SELECT name FROM warehouses WHERE id=t.to_wh_id)
            FROM transfers t
            JOIN warehouses wh ON wh.id=t.from_wh_id
            WHERE t.product_id=%s {wh_cond_from.replace('t.from_wh_id','t.from_wh_id')}

            UNION ALL

            SELECT 'Transfer (in)', 'TRF-'||CAST(t.id AS TEXT), t.doc_date,
                   t.to_wh_id, wh.name, t.qty, 'From: '||(SELECT name FROM warehouses WHERE id=t.from_wh_id)
            FROM transfers t
            JOIN warehouses wh ON wh.id=t.to_wh_id
            WHERE t.product_id=%s {wh_cond_to.replace('t.to_wh_id','t.to_wh_id')}

            UNION ALL

            SELECT 'Credit Note', cn.num, cn.doc_date,
                   cn.warehouse_id, wh.name, cni.qty, 'Return from: '||cn.customer
            FROM credit_note_items cni
            JOIN credit_notes cn ON cn.id=cni.credit_note_id
            JOIN warehouses wh ON wh.id=cn.warehouse_id
            WHERE cni.product_id=%s AND cn.status='applied' {wh_cond.replace('t.','cn.')}

            UNION ALL

            SELECT 'Debit Note', dn.num, dn.doc_date,
                   dn.warehouse_id, wh.name, -dni.qty, 'Return to: '||dn.supplier
            FROM debit_note_items dni
            JOIN debit_notes dn ON dn.id=dni.debit_note_id
            JOIN warehouses wh ON wh.id=dn.warehouse_id
            WHERE dni.product_id=%s AND dn.status='applied' {wh_cond.replace('t.','dn.')}

            ORDER BY doc_date DESC, doc_ref DESC
        """, [pid]*7).fetchall()

        current_stock = {r['warehouse_id']: r['qty'] for r in
                         db.execute("SELECT warehouse_id, qty FROM stock WHERE product_id=%s", (pid,)).fetchall()}
    return render_template('stock_movements.html',
        product=product, movements=movements, warehouses=warehouses,
        wh_filter=wh_filter, current_stock=current_stock)


# ── Invoice Payments ──────────────────────────────────────────────────────────

@app.route('/sales/<int:sid>/payment', methods=['POST'])
@admin_required
def add_payment(sid):
    amount = float(request.form.get('amount', 0))
    if amount <= 0:
        flash('Amount must be positive', 'error')
        return redirect(url_for('view_sale', sid=sid))
    with get_db() as db:
        method = request.form.get('method', 'bank')
        payment_date = request.form['payment_date']
        notes = request.form.get('notes', '')
        sale = db.execute("SELECT num, total, currency, customer, customer_id FROM sales WHERE id=%s", (sid,)).fetchone()
        tid = db.execute(
            'INSERT INTO transactions(doc_date,type,method,"desc",amount,currency,contact_id,contact,ref_doc) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id',
            (payment_date, 'income', method, f"Payment {sale['num']}" + (f" — {notes}" if notes else ''),
             amount, sale.get('currency') or 'GBP', sale.get('customer_id'), sale.get('customer') or '', sale['num'])).fetchone()['id']
        db.execute(
            "INSERT INTO invoice_payments(sale_id,payment_date,amount,method,notes,created_at,transaction_id,linked) VALUES(%s,%s,%s,%s,%s,%s,%s,0)",
            (sid, payment_date, amount, method, notes, datetime.utcnow().isoformat(), tid))
        _sale_recompute_paid(db, sid)
        db.commit()
    flash(f'Payment recorded and posted to {method}', 'success')
    return redirect(url_for('view_sale', sid=sid))


@app.route('/sales/<int:sid>/payment/<int:pid>/delete', methods=['POST'])
@superadmin_required
def delete_payment(sid, pid):
    with get_db() as db:
        pmt = db.execute("SELECT amount, payment_date, transaction_id, linked FROM invoice_payments WHERE id=%s AND sale_id=%s", (pid, sid)).fetchone()
        sale = db.execute("SELECT num, total FROM sales WHERE id=%s", (sid,)).fetchone()
        db.execute("DELETE FROM invoice_payments WHERE id=%s AND sale_id=%s", (pid, sid))
        kept = False
        if pmt and pmt['linked'] and pmt['transaction_id']:
            # Entry was in Finance before it was linked: keep the money, drop the link
            _tx_refresh_ref(db, pmt['transaction_id'])
            kept = True
        elif pmt and pmt['transaction_id']:
            db.execute("DELETE FROM transactions WHERE id=%s", (pmt['transaction_id'],))
        elif pmt and sale:
            db.execute(
                'DELETE FROM transactions WHERE ref_doc=%s AND type=\'income\' AND doc_date=%s AND ABS(amount - %s) < 0.005',
                (sale['num'], pmt['payment_date'], float(pmt['amount'])))
        _sale_recompute_paid(db, sid)
        db.commit()
    flash('Payment unlinked — the bank entry stays in Finance' if kept else 'Payment removed', 'success')
    return redirect(url_for('view_sale', sid=sid))


# ── Export helpers ────────────────────────────────────────────────────────────

def _fmt_due(d):
    try:
        return date.fromisoformat(str(d)[:10]).strftime('%d/%m/%y')
    except (TypeError, ValueError):
        return str(d or '')


def generate_invoice_pdf(sale, items, customer=None, company=None, doc_title='INVOICE'):
    from reportlab.lib.pagesizes import A4
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer, HRFlowable, Image, KeepTogether
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.lib.enums import TA_RIGHT, TA_CENTER
    from reportlab.graphics.barcode import code128

    from html import escape
    from datetime import date as invoice_date
    def safe(value):
        return escape(str(value or '')).replace('\n', '<br/>')
    sale = {k: safe(v) if isinstance(v, str) else v for k, v in sale.items()}
    items = [{k: safe(v) if isinstance(v, str) else v for k, v in item.items()} for item in items]
    customer = {k: safe(v) if isinstance(v, str) else v for k, v in (customer or {}).items()}
    company = dict(company or {})
    logo_key_raw = company.get('co_logo', '')
    company = {k: safe(v) if isinstance(v, str) else v for k, v in company.items()}
    ACCENT   = colors.HexColor('#20324a')
    GOLD = colors.HexColor('#d9a024')
    ACCENT2  = colors.HexColor('#dce3eb')
    MUTED    = colors.HexColor('#64748b')
    WHITE    = colors.white
    LIGHT_BG = colors.HexColor('#f4f6f9')

    buf = io.BytesIO()
    W, H = A4
    pdf = SimpleDocTemplate(buf, pagesize=A4,
                            topMargin=22*mm, bottomMargin=22*mm,
                            leftMargin=18*mm, rightMargin=18*mm)

    CURRENCY_SYM = {'GBP': '£', 'USD': '$', 'EUR': '€', 'PLN': 'zł'}
    sym = CURRENCY_SYM.get(sale.get('currency', 'GBP'), '£')

    styles = getSampleStyleSheet()
    def ps(name, **kw):
        return ParagraphStyle(name, parent=styles['Normal'], **kw)

    normal    = ps('n', fontSize=9, leading=13, textColor=ACCENT)
    normal_r  = ps('nr', fontSize=9, leading=13, alignment=TA_RIGHT)
    small_m   = ps('sm', fontSize=8, leading=11, textColor=MUTED)
    small_mr  = ps('smr', fontSize=8, leading=11, textColor=MUTED, alignment=TA_RIGHT)
    label_s   = ps('lb', fontSize=7, leading=10, textColor=MUTED, fontName='Helvetica-Bold',
                   spaceAfter=1)
    inv_title = ps('it', fontSize=30, leading=34, fontName='Helvetica-Bold', textColor=ACCENT, alignment=TA_RIGHT)
    co_name_s = ps('cn', fontSize=11, fontName='Helvetica-Bold', textColor=ACCENT, leading=14)
    bill_name = ps('bn', fontSize=9, fontName='Helvetica-Bold', leading=13)

    co = company or {}
    elements = []

    # ── TOP BANNER ────────────────────────────────────────────────────────────
    logo_cell = Paragraph('NEON', ps('brand', fontSize=28, leading=32, fontName='Helvetica-Bold', textColor=ACCENT))
    logo_key = logo_key_raw
    if logo_key:
        logo_path = os.path.normpath(os.path.join(UPLOAD_FOLDER, '..', logo_key))
        if os.path.exists(logo_path):
            try:
                img = Image(logo_path)
                img._restrictSize(55*mm, 22*mm)
                logo_cell = img
            except Exception:
                pass

    banner = Table(
        [[logo_cell, Paragraph(doc_title, inv_title)]],
        colWidths=[90*mm, 80*mm]
    )
    banner.setStyle(TableStyle([
        ('VALIGN', (0,0), (-1,-1), 'MIDDLE'),
        ('PADDING', (0,0), (-1,-1), 0),
    ]))
    elements.append(banner)
    elements.append(Spacer(1, 3*mm))
    elements.append(HRFlowable(width='100%', thickness=2, color=GOLD))
    elements.append(Spacer(1, 5*mm))

    # ── FROM / INVOICE META ───────────────────────────────────────────────────
    co_block = []
    if co.get('co_company'):
        co_block.append(Paragraph(co['co_company'], co_name_s))
    for line in filter(None, [co.get('co_address'), co.get('co_address2')]):
        co_block.append(Paragraph(line, small_m))
    addr_parts = ' '.join(filter(None, [co.get('co_city',''), co.get('co_postcode','')]))
    if addr_parts: co_block.append(Paragraph(addr_parts, small_m))
    if co.get('co_country'): co_block.append(Paragraph(co['co_country'], small_m))
    if co.get('co_vat'):     co_block.append(Paragraph(f"VAT No: {co['co_vat']}", small_m))
    if co.get('co_registration'):
        co_block.append(Paragraph(f"Company No: {co['co_registration']}", small_m))
    if co.get('co_phone'):
        co_block.append(Paragraph(f"Tel: {co['co_phone']}", small_m))
    if co.get('co_email'):
        co_block.append(Paragraph(f"Email: {co['co_email']}", small_m))


    try:
        sale['doc_date'] = invoice_date.fromisoformat(str(sale.get('doc_date'))[:10]).strftime('%d/%m/%y')
    except (TypeError, ValueError):
        pass
    if doc_title == 'CREDIT NOTE':
        status_badge = str(sale.get('status') or 'draft').upper()
        status_color = '#1a8a4a' if status_badge == 'APPLIED' else '#c0392b'
    else:
        status_badge = 'PAID' if sale.get('paid') else 'UNPAID'
        status_color = '#1a8a4a' if sale.get('paid') else '#c0392b'

    meta_table = Table([
        [Paragraph(f'<font color="#888888" size="7">{doc_title} NUMBER</font>', label_s),
         Paragraph(f"<b>{sale['num']}</b>", normal_r)],
        [Paragraph('<font color="#888888" size="7">DATE</font>', label_s),
         Paragraph(str(sale.get('doc_date') or ''), normal_r)],
    ] + ([[Paragraph('<font color="#888888" size="7">DUE DATE</font>', label_s),
           Paragraph(f"<b>{_fmt_due(sale.get('due_date'))}</b>", normal_r)]]
         if doc_title == 'INVOICE' and sale.get('due_date') else []) + [
        [Paragraph('<font color="#888888" size="7">STATUS</font>', label_s),
         Paragraph(f"<font color='{status_color}'><b>{status_badge}</b></font>", normal_r)],
    ], colWidths=[30*mm, 40*mm])
    meta_table.setStyle(TableStyle([
        ('VALIGN', (0,0), (-1,-1), 'MIDDLE'),
        ('LEFTPADDING',  (0,0), (-1,-1), 0),
        ('RIGHTPADDING', (0,0), (-1,-1), 0),
        ('TOPPADDING',   (0,0), (-1,-1), 3),
        ('BOTTOMPADDING',(0,0), (-1,-1), 3),
    ]))

    from_col = [[Paragraph('<font color="#888888" size="7">FROM</font>', label_s)] + co_block]

    info_table = Table(
        [[from_col[0], meta_table]],
        colWidths=[100*mm, 70*mm]
    )
    info_table.setStyle(TableStyle([
        ('VALIGN', (0,0), (-1,-1), 'TOP'),
        ('PADDING', (0,0), (-1,-1), 0),
    ]))
    elements.append(info_table)
    elements.append(Spacer(1, 6*mm))

    # ── BILL TO ───────────────────────────────────────────────────────────────
    elements.append(HRFlowable(width='100%', thickness=0.5, color=ACCENT2))
    elements.append(Spacer(1, 4*mm))

    bill_block = [Paragraph('<font color="#888888" size="7">BILL TO</font>', label_s)]
    if customer:
        bill_block.append(Paragraph(customer.get('company') or customer.get('name') or sale.get('customer') or '', bill_name))
        for line in filter(None, [customer.get('address'), customer.get('address2')]):
            bill_block.append(Paragraph(line, small_m))
        if customer.get('city'):     bill_block.append(Paragraph(customer['city'], small_m))
        if customer.get('postcode'): bill_block.append(Paragraph(customer['postcode'], small_m))
        if customer.get('country'):    bill_block.append(Paragraph(customer['country'], small_m))
        if customer.get('vat_number'): bill_block.append(Paragraph(f"VAT No: {customer['vat_number']}", small_m))

    if not customer:
        bill_block.append(Paragraph(sale.get('customer') or 'Customer', bill_name))
    billing = Table([[bill_block]], colWidths=[170*mm])
    billing.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,-1),LIGHT_BG),('LEFTPADDING',(0,0),(-1,-1),12),('TOPPADDING',(0,0),(-1,-1),10),('BOTTOMPADDING',(0,0),(-1,-1),10)]))
    elements.append(billing)
    elements.append(Spacer(1, 6*mm))

    # ── LINE ITEMS TABLE ──────────────────────────────────────────────────────
    has_disc = any(i.get('discount_pct', 0) for i in items)
    has_ctns = False  # carton columns / CTNs total removed from the invoice

    hdr = ['Description', 'Qty', 'Unit']
    col_w_map = [80*mm, 14*mm, 12*mm]
    if has_ctns:
        hdr.append('Pcs/CTN')
        col_w_map.append(16*mm)
        hdr.append('CTNs')
        col_w_map.append(14*mm)
    hdr.append('Unit Price')
    col_w_map.append(26*mm)
    if has_disc:
        hdr.append('Disc%')
        col_w_map.append(14*mm)
    hdr.append('Amount')
    col_w_map.append(26*mm)
    # trim description col to fit page
    used = sum(col_w_map[1:])
    col_w_map[0] = 170*mm - used
    col_w = col_w_map
    span_start = len(hdr) - 2

    desc_s = ps('desc', fontSize=9, leading=11, textColor=ACCENT)   # same font, tighter line spacing
    data = [hdr]
    for i in items:
        ctn_qty = i.get('carton_qty') or 0
        line_total = i['qty'] * i['price'] * (1 - i.get('discount_pct', 0) / 100)
        art = (i.get('article') or '').strip()
        desc_cell = Paragraph(i['product_name'] + (f"<br/><font size='7' color='#64748b'>Art. {art}</font>" if art else ''), desc_s)
        row = [desc_cell, f"{i['qty']:g}", i.get('unit', '')]
        if has_ctns:
            row.append(f"{int(ctn_qty)}" if ctn_qty > 0 else '—')
            row.append(f"{i['qty']/ctn_qty:g}" if ctn_qty > 0 else '—')
        row.append(f"{sym}{i['price']:,.4f}")
        if has_disc:
            row.append(f"{i.get('discount_pct',0):g}%")
        row.append(f"{sym}{line_total:,.2f}")
        data.append(row)

    n = len(items)
    num_cols = len(hdr)

    item_data = list(data)
    data = []
    def total_row(label, value, bold=False):
        fn = 'Helvetica-Bold' if bold else 'Helvetica'
        sz = 10 if bold else 9
        return [
            Paragraph(f"<font name='{fn}' size='{sz}'>{label}</font>", normal_r),
            Paragraph(f"<font name='{fn}' size='{sz}'>{value}</font>", normal_r),
        ]

    line_sum = sum(i['qty'] * i['price'] * (1 - i.get('discount_pct', 0) / 100) for i in items)
    data.append(total_row('Subtotal', f"{sym}{line_sum:,.2f}"))
    if sale.get('discount', 0):
        disc_amt = line_sum * sale['discount'] / 100
        data.append(total_row(f"Discount ({sale['discount']:g}%)", f"−{sym}{disc_amt:,.2f}"))
    if sale.get('delivery_charge', 0):
        data.append(total_row('Delivery', f"{sym}{sale['delivery_charge']:,.2f}"))
    if sale.get('tax_pct', 0):
        data.append(total_row(f"VAT ({sale['tax_pct']:g}%)", f"{sym}{sale['tax_amount']:,.2f}"))
    data.append(total_row(f"{doc_title} TOTAL", f"{sym}{sale['total']:,.2f}", bold=True))
    if has_ctns:
        total_c = sum(i['qty'] / i['carton_qty'] for i in items if (i.get('carton_qty') or 0) > 0)
        data.append(total_row('Total CTNs', f"{total_c:g}"))
    t = Table(item_data, colWidths=col_w, repeatRows=1)
    t.setStyle(TableStyle([
        ('BACKGROUND',(0,0),(-1,0),ACCENT),('TEXTCOLOR',(0,0),(-1,0),WHITE),
        ('FONTNAME',(0,0),(-1,0),'Helvetica-Bold'),('FONTSIZE',(0,0),(-1,-1),8.5),
        ('VALIGN',(0,0),(-1,-1),'TOP'),('ROWBACKGROUNDS',(0,1),(-1,-1),[WHITE,LIGHT_BG]),
        ('LINEBELOW',(0,1),(-1,-1),.35,ACCENT2),('ALIGN',(1,0),(-1,-1),'RIGHT'),
        ('LEFTPADDING',(0,0),(-1,-1),7),('RIGHTPADDING',(0,0),(-1,-1),7),
        ('TOPPADDING',(0,0),(-1,0),7),('BOTTOMPADDING',(0,0),(-1,0),7),
        ('TOPPADDING',(0,1),(-1,-1),4),('BOTTOMPADDING',(0,1),(-1,-1),4),
    ]))
    elements.append(t)
    totals = Table(data,colWidths=[48*mm,36*mm],hAlign='RIGHT')
    totals.setStyle(TableStyle([
        ('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6),
        ('LEFTPADDING',(0,0),(-1,-1),8),('RIGHTPADDING',(0,0),(-1,-1),8),
        ('BACKGROUND',(0,-1),(-1,-1),colors.HexColor('#fff4d9')),
        ('LINEABOVE',(0,-1),(-1,-1),1.5,GOLD),
    ]))
    elements.append(KeepTogether([Spacer(1,4*mm),totals]))

    # ── NOTES ─────────────────────────────────────────────────────────────────
    if sale.get('delivery_method'):
        elements.append(Spacer(1, 5*mm))
        elements.append(Paragraph(f"<b>Delivery:</b> {sale['delivery_method']}", small_m))
    if sale.get('notes'):
        elements.append(Spacer(1, 5*mm))
        elements.append(Paragraph(f"<b>Notes:</b> {sale['notes']}", small_m))

    # ── FOOTER: bank details + barcode ────────────────────────────────────────
    # A credit note isn't a payment request, so it has no bank/payment-reference block.
    bank_parts = []
    if doc_title != 'CREDIT NOTE':
        if co.get('co_bank_name'):      bank_parts.append(('Bank', co['co_bank_name']))
        if co.get('co_sort_code'):      bank_parts.append(('Sort Code', co['co_sort_code']))
        if co.get('co_account_number'): bank_parts.append(('Account No', co['co_account_number']))

    elements.append(Spacer(1, 8*mm))
    elements.append(HRFlowable(width='100%', thickness=0.5, color=ACCENT2))
    elements.append(Spacer(1, 3*mm))

    bc = code128.Code128(sale['num'], barHeight=10*mm, barWidth=0.85, humanReadable=True, fontSize=7)
    bc_label = Paragraph(f'<font color="#888888" size="7">{doc_title} REF</font>', label_s)

    if bank_parts:
        elements.append(Paragraph('BANK DETAILS', label_s))
        elements.append(Paragraph(f"Payment reference: <b>{sale['num']}</b>", small_m))
        elements.append(Spacer(1, 3*mm))
        bank_cells = [Paragraph(f"<font color='#888888' size='7'>{k}</font><br/><b>{v}</b>", normal)
                      for k, v in bank_parts]
        bw = 110*mm / max(len(bank_parts), 1)
        bank_tbl = Table([bank_cells], colWidths=[bw]*len(bank_parts))
        bank_tbl.setStyle(TableStyle([
            ('VALIGN', (0,0), (-1,-1), 'TOP'),
            ('LEFTPADDING',  (0,0), (-1,-1), 0),
            ('RIGHTPADDING', (0,0), (-1,-1), 0),
        ]))
        footer_row = Table([[bank_tbl, [bc_label, bc]]], colWidths=[110*mm, 60*mm])
    else:
        footer_row = Table([['', [bc_label, bc]]], colWidths=[110*mm, 60*mm])

    footer_row.setStyle(TableStyle([
        ('VALIGN',        (0,0), (-1,-1), 'TOP'),
        ('ALIGN',         (1,0), (1,0),   'RIGHT'),
        ('LEFTPADDING',   (0,0), (-1,-1), 0),
        ('RIGHTPADDING',  (0,0), (-1,-1), 0),
        ('TOPPADDING',    (0,0), (-1,-1), 0),
        ('BOTTOMPADDING', (0,0), (-1,-1), 0),
    ]))
    elements.append(footer_row)

    def page_frame(canvas, doc):
        canvas.saveState()
        canvas.setTitle(str(doc_title)+' '+sale['num'])
        canvas.setAuthor('NEON')
        canvas.setStrokeColor(ACCENT2)
        canvas.line(18*mm,17*mm,W-18*mm,17*mm)
        canvas.setFont('Helvetica',8)
        canvas.setFillColor(MUTED)
        canvas.drawString(18*mm,12*mm,'NEON | '+str(doc_title)+' | '+sale['num'])
        canvas.drawRightString(W-18*mm,12*mm,'Page '+str(doc.page))
        if doc.page > 1:
            canvas.setFillColor(ACCENT)
            canvas.setFont('Helvetica-Bold',9)
            canvas.drawString(18*mm,H-15*mm,str(doc_title)+' / '+sale['num'])
            canvas.setStrokeColor(GOLD)
            canvas.line(18*mm,H-18*mm,W-18*mm,H-18*mm)
        canvas.restoreState()
    pdf.build(elements,onFirstPage=page_frame,onLaterPages=page_frame)
    return buf.getvalue()


def generate_delivery_note_pdf(sale, items, customer=None, company=None):
    """Price-free packing and delivery document, with repeating page furniture."""
    from html import escape
    from datetime import date
    from reportlab.lib.pagesizes import A4
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer, KeepTogether, Image, Flowable
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import mm

    navy = colors.HexColor('#20324a')
    gold = colors.HexColor('#d9a024')
    grey = colors.HexColor('#64748b')
    line = colors.HexColor('#dce3eb')
    pale = colors.HexColor('#f4f6f9')
    co, contact = company or {}, customer or {}
    width = 178*mm
    ref = str(sale.get('num') or '')
    def text(value):
        return escape(str(value or '')).replace('\n', '<br/>')
    body = ParagraphStyle('delivery-body', fontName='Helvetica', fontSize=9, leading=13, textColor=navy)
    small = ParagraphStyle('delivery-small', parent=body, fontSize=8, leading=11, textColor=grey)
    heading = ParagraphStyle('delivery-heading', parent=body, fontName='Helvetica-Bold', fontSize=11, leading=15)
    label = ParagraphStyle('delivery-label', parent=small, fontName='Helvetica-Bold', fontSize=7, leading=11)
    def para(value, style=body):
        return Paragraph(text(value), style)
    def table_style(extra=()):
        return TableStyle([('VALIGN',(0,0),(-1,-1),'TOP'), ('LEFTPADDING',(0,0),(-1,-1),10),
            ('RIGHTPADDING',(0,0),(-1,-1),10), ('TOPPADDING',(0,0),(-1,-1),6),
            ('BOTTOMPADDING',(0,0),(-1,-1),6)] + list(extra))

    class CheckBox(Flowable):
        def __init__(self):
            Flowable.__init__(self)
            self.width = self.height = 10
        def draw(self):
            self.canv.setStrokeColor(grey)
            self.canv.setLineWidth(.6)
            self.canv.rect(0,0,9,9)

    def page_frame(canvas, doc):
        canvas.saveState()
        canvas.setFillColor(gold)
        canvas.rect(16*mm, A4[1]-13*mm, width, 1.2*mm, fill=1, stroke=0)
        if doc.page > 1:
            canvas.setFont('Helvetica-Bold',9)
            canvas.setFillColor(navy)
            canvas.drawString(16*mm,A4[1]-17*mm,'NEON / DELIVERY NOTE')
            canvas.setFont('Helvetica',8)
            canvas.drawRightString(A4[0]-16*mm,A4[1]-17*mm,ref)
        canvas.setStrokeColor(line)
        canvas.line(16*mm,17*mm,A4[0]-16*mm,17*mm)
        canvas.setFillColor(grey)
        canvas.setFont('Helvetica',8)
        canvas.drawString(16*mm,12*mm,'Delivery note | '+ref)
        canvas.drawRightString(A4[0]-16*mm,12*mm,'Page '+str(doc.page))
        canvas.restoreState()

    buf = io.BytesIO()
    pdf = SimpleDocTemplate(buf,pagesize=A4,leftMargin=16*mm,rightMargin=16*mm,
        topMargin=19*mm,bottomMargin=24*mm,title='Delivery Note '+ref,author='NEON')
    brand = para('NEON',ParagraphStyle('brand',parent=heading,fontSize=28,leading=32))
    logo_key = co.get('co_logo')
    if logo_key:
        logo_path = os.path.join(UPLOAD_FOLDER, str(logo_key))
        if os.path.isfile(logo_path):
            try:
                brand = Image(logo_path)
                brand._restrictSize(45*mm,20*mm)
                brand.hAlign = 'LEFT'
            except Exception:
                pass
    title = ParagraphStyle('delivery-title',parent=heading,fontSize=24,leading=28,alignment=2)
    header = Table([[brand,para('DELIVERY NOTE',title)]],colWidths=[60*mm,118*mm])
    header.setStyle(table_style([('LEFTPADDING',(0,0),(-1,-1),0),('RIGHTPADDING',(0,0),(-1,-1),0)]))
    elements = [header,Spacer(1,3*mm)]
    try:
        doc_date = date.fromisoformat(str(sale.get('doc_date') or '')[:10]).strftime('%d/%m/%y')
    except ValueError:
        doc_date = str(sale.get('doc_date') or '—')
    metadata = Table([[para('INVOICE / DELIVERY REF',label),para('DOCUMENT DATE',label),para('DELIVERY METHOD',label)],
        [para(ref,heading),para(doc_date,heading),para(sale.get('delivery_method') or 'Not specified')]],
        colWidths=[69*mm,49*mm,60*mm])
    metadata.setStyle(table_style([('BACKGROUND',(0,0),(-1,-1),pale),
        ('BOTTOMPADDING',(0,0),(-1,0),1),('TOPPADDING',(0,1),(-1,1),0)]))
    elements.extend([metadata,Spacer(1,4*mm)])
    recipient = [para('DELIVER TO',label),para(contact.get('company') or contact.get('name') or sale.get('customer') or 'Customer',heading)]
    if contact.get('company') and contact.get('name') != contact.get('company'):
        recipient.append(para(contact.get('name')))
    for key in ('address','address2','city','postcode','country','phone'):
        if contact.get(key): recipient.append(para(contact[key]))
    sender = [para('FROM',label),para(co.get('co_company') or 'NEON',heading)]
    for key in ('co_address','co_address2','co_city','co_postcode','co_phone','co_email'):
        if co.get(key): sender.append(para(co[key],small))
    addresses = Table([[recipient,sender]],colWidths=[106*mm,72*mm])
    addresses.setStyle(table_style([('LEFTPADDING',(0,0),(-1,-1),0)]))
    elements.extend([addresses,Spacer(1,3*mm)])
    has_cartons = any(float(i.get('carton_qty') or 0)>0 for i in items)
    headers = ['#','PRODUCT / ARTICLE','QTY','UNIT'] + (['CARTONS'] if has_cartons else []) + ['CHECK']
    widths = [9*mm,(98 if not has_cartons else 78)*mm,20*mm,20*mm] + ([20*mm] if has_cartons else []) + [31*mm]
    white = ParagraphStyle('delivery-white',parent=label,textColor=colors.white)
    rows = [[para(h,white) for h in headers]]
    # Same fonts as before, tighter line spacing so the rows stay compact
    row_body = ParagraphStyle('delivery-row', parent=body, leading=11)
    row_small = ParagraphStyle('delivery-row-small', parent=small, leading=10)
    row_qty = ParagraphStyle('delivery-row-qty', parent=heading, leading=13)
    for index,item in enumerate(items,1):
        description = [para(item.get('product_name') or 'Product',row_body)]
        if item.get('article'): description.append(para('Article: '+str(item['article']),row_small))
        row = [para(index,row_small),description,para(format(float(item.get('qty') or 0),'g'),row_qty),para(item.get('unit') or '—',row_body)]
        if has_cartons:
            carton = float(item.get('carton_qty') or 0)
            row.append(para(format(float(item.get('qty') or 0)/carton,'.3g') if carton>0 else '—',row_body))
        rows.append(row+[CheckBox()])
    listing = Table(rows,colWidths=widths,repeatRows=1,hAlign='CENTER')
    listing.setStyle(table_style([('BACKGROUND',(0,0),(-1,0),navy),
        ('ROWBACKGROUNDS',(0,1),(-1,-1),[colors.white,pale]),
        ('LINEBELOW',(0,1),(-1,-1),.4,line),('LEFTPADDING',(0,0),(-1,-1),6),
        ('RIGHTPADDING',(0,0),(-1,-1),6),
        ('TOPPADDING',(0,1),(-1,-1),3),('BOTTOMPADDING',(0,1),(-1,-1),3)]))
    elements.append(listing)
    elements.extend([Spacer(1,3*mm),para(str(len(items))+' product lines • Check quantities against the goods received.',small)])
    if sale.get('notes'):
        elements.extend([Spacer(1,3*mm),para('DELIVERY NOTES',label),para(sale['notes'])])
    receipt = Table([[para('RECEIVED BY',label),para('DATE / TIME',label)],
        [para('Name: __________________________'),para('__________________________')],
        [para('Signature: _______________________'),para('Driver: _____________________')],
        [para('SHORTAGES / DAMAGE / COMMENTS',label),''],['','']],colWidths=[100*mm,78*mm])
    receipt.setStyle(table_style([('BOX',(0,0),(-1,-1),.6,line),('SPAN',(0,3),(-1,3)),
        ('SPAN',(0,4),(-1,4)),('BOTTOMPADDING',(0,4),(-1,4),15)]))
    elements.append(KeepTogether([Spacer(1,4*mm),receipt]))
    pdf.build(elements,onFirstPage=page_frame,onLaterPages=page_frame)
    return buf.getvalue()


def generate_statement_pdf(customer, invoices, company=None, payments=None, credits=None, supplier=False):
    from reportlab.lib.pagesizes import A4
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer, HRFlowable, Image
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.lib.enums import TA_RIGHT
    from datetime import date as _dt_date

    ACCENT   = colors.HexColor('#1a1a2e')
    ACCENT2  = colors.HexColor('#e8e6df')
    MUTED    = colors.HexColor('#666666')
    WHITE    = colors.white
    LIGHT_BG = colors.HexColor('#f8f8f6')

    buf = io.BytesIO()
    pdf = SimpleDocTemplate(buf, pagesize=A4, topMargin=14*mm, bottomMargin=20*mm, leftMargin=18*mm, rightMargin=18*mm)

    styles = getSampleStyleSheet()
    def ps(name, **kw):
        return ParagraphStyle(name, parent=styles['Normal'], **kw)

    normal   = ps('st_n',  fontSize=9,  leading=13)
    normal_r = ps('st_nr', fontSize=9,  leading=13, alignment=TA_RIGHT)
    small_m  = ps('st_sm', fontSize=8,  leading=11, textColor=MUTED)
    label_s  = ps('st_lb', fontSize=7,  leading=10, textColor=MUTED, fontName='Helvetica-Bold', spaceAfter=1)
    inv_title= ps('st_it', fontSize=28, fontName='Helvetica-Bold', textColor=ACCENT, alignment=TA_RIGHT)
    co_name_s= ps('st_cn', fontSize=11, fontName='Helvetica-Bold', textColor=ACCENT, leading=14)
    bill_name= ps('st_bn', fontSize=9,  fontName='Helvetica-Bold', leading=13)

    co = company or {}
    elements = []

    logo_cell = ''
    logo_key = co.get('co_logo', '')
    if logo_key:
        logo_path = os.path.normpath(os.path.join(UPLOAD_FOLDER, '..', logo_key))
        if os.path.exists(logo_path):
            try:
                img = Image(logo_path); img._restrictSize(55*mm, 22*mm); logo_cell = img
            except Exception:
                pass
    banner = Table([[logo_cell, Paragraph('SUPPLIER STATEMENT' if supplier else 'STATEMENT', inv_title)]], colWidths=[90*mm, 80*mm])
    banner.setStyle(TableStyle([('VALIGN', (0,0), (-1,-1), 'MIDDLE'), ('PADDING', (0,0), (-1,-1), 0)]))
    elements.append(banner)
    elements.append(Spacer(1, 3*mm))
    elements.append(HRFlowable(width='100%', thickness=2, color=ACCENT))
    elements.append(Spacer(1, 5*mm))

    co_block = []
    if co.get('co_company'): co_block.append(Paragraph(co['co_company'], co_name_s))
    for line in filter(None, [co.get('co_address'), co.get('co_address2')]): co_block.append(Paragraph(line, small_m))
    addr_parts = ' '.join(filter(None, [co.get('co_city',''), co.get('co_postcode','')]))
    if addr_parts: co_block.append(Paragraph(addr_parts, small_m))
    if co.get('co_country'): co_block.append(Paragraph(co['co_country'], small_m))
    if co.get('co_vat'):     co_block.append(Paragraph(f"VAT No: {co['co_vat']}", small_m))

    meta_table = Table([
        [Paragraph('<font color="#888888" size="7">STATEMENT DATE</font>', label_s), Paragraph(fmt_dmy(_dt_date.today()), normal_r)],
    ], colWidths=[40*mm, 30*mm])
    meta_table.setStyle(TableStyle([
        ('VALIGN', (0,0), (-1,-1), 'MIDDLE'),
        ('LEFTPADDING', (0,0), (-1,-1), 0), ('RIGHTPADDING', (0,0), (-1,-1), 0),
        ('TOPPADDING', (0,0), (-1,-1), 3),  ('BOTTOMPADDING', (0,0), (-1,-1), 3),
    ]))
    info_table = Table([[co_block, meta_table]], colWidths=[100*mm, 70*mm])
    info_table.setStyle(TableStyle([('VALIGN', (0,0), (-1,-1), 'TOP'), ('PADDING', (0,0), (-1,-1), 0)]))
    elements.append(info_table)
    elements.append(Spacer(1, 6*mm))

    elements.append(HRFlowable(width='100%', thickness=0.5, color=ACCENT2))
    elements.append(Spacer(1, 4*mm))
    bill_block = [Paragraph('<font color="#888888" size="7">ACCOUNT</font>', label_s)]
    cname = customer.get('company') or customer.get('name', '')
    bill_block.append(Paragraph(cname, bill_name))
    for line in filter(None, [customer.get('address'), customer.get('address2')]): bill_block.append(Paragraph(line, small_m))
    if customer.get('city'):     bill_block.append(Paragraph(customer['city'], small_m))
    if customer.get('postcode'): bill_block.append(Paragraph(customer['postcode'], small_m))
    if customer.get('email'):    bill_block.append(Paragraph(customer['email'], small_m))
    if customer.get('vat_number'): bill_block.append(Paragraph(f"VAT No: {customer['vat_number']}", small_m))
    elements.append(Table([[bill_block]], colWidths=[170*mm]))
    elements.append(Spacer(1, 6*mm))

    # Build chronological events: invoice (charge), payment (credit), credit note (credit)
    events = []
    for inv in invoices or []:
        num = inv.get('num', '')
        inv_total = float(inv.get('total', 0))
        paid = float(inv.get('paid_amount', 0) or 0)
        outstanding = inv_total - paid
        doc_word = 'Purchase' if supplier else 'Invoice'
        if paid > 0.005:
            if outstanding <= 0.005:
                desc = f"{doc_word} — <font color='#1a8a4a'>paid in full</font>"
            else:
                desc = f"{doc_word} — paid £{paid:,.2f} · <font color='#c0392b'>owed £{outstanding:,.2f}</font>"
        else:
            desc = doc_word
        events.append({
            'date': inv.get('doc_date', ''),
            'ref': num,
            'desc': desc,
            'charge': inv_total,
            'credit': 0.0,
        })
    for pmt in payments or []:
        method = (pmt.get('method') or 'bank').title()
        events.append({
            'date': pmt.get('payment_date', ''),
            'ref': pmt.get('sale_num', ''),
            'desc': f"Payment ({method})",
            'charge': 0.0,
            'credit': float(pmt.get('amount', 0)),
        })
    for cn in credits or []:
        ref = cn.get('num', '')
        against = f" against {cn['sale_num']}" if cn.get('sale_num') else ''
        events.append({
            'date': cn.get('doc_date', ''),
            'ref': ref,
            'desc': f"{'Debit Note' if supplier else 'Credit Note'}{against}",
            'charge': 0.0,
            'credit': float(cn.get('total', 0)),
        })
    events.sort(key=lambda e: (e['date'] or '', 0 if e['charge'] > 0 else 1))

    hdr = ['Date', 'Reference', 'Description', 'Charges', 'Payments / Credits', 'Balance']
    col_w = [22*mm, 28*mm, 50*mm, 24*mm, 24*mm, 22*mm]
    data = [hdr]
    total_charged = total_credited = 0.0
    balance = 0.0
    for ev in events:
        balance = round(balance + ev['charge'] - ev['credit'], 2)  # no £-0.00 from float dust
        total_charged += ev['charge']
        total_credited += ev['credit']
        charge_txt = f"£{ev['charge']:,.2f}" if ev['charge'] > 0 else ''
        credit_txt = f"£{ev['credit']:,.2f}" if ev['credit'] > 0 else ''
        bal_color = '#c0392b' if balance > 0.005 else ('#1a8a4a' if balance < -0.005 else '#666666')
        data.append([
            fmt_dmy(ev['date']),
            ev['ref'],
            Paragraph(ev['desc'], normal),
            Paragraph(charge_txt, normal_r),
            Paragraph(credit_txt, normal_r),
            Paragraph(f"<font color='{bal_color}'>£{balance:,.2f}</font>", normal_r),
        ])

    total_out = balance
    n = len(events)
    out_color = '#c0392b' if total_out > 0.005 else '#1a8a4a'
    data.append([
        Paragraph('<b>TOTAL</b>', normal), '', '',
        Paragraph(f"<b>£{total_charged:,.2f}</b>", normal_r),
        Paragraph(f"<b>£{total_credited:,.2f}</b>", normal_r),
        Paragraph(f"<font color='{out_color}'><b>£{total_out:,.2f}</b></font>", normal_r),
    ])

    t = Table(data, colWidths=col_w, repeatRows=1)
    t.setStyle(TableStyle([
        ('BACKGROUND', (0,0), (-1,0), ACCENT), ('TEXTCOLOR', (0,0), (-1,0), WHITE),
        ('FONTNAME', (0,0), (-1,0), 'Helvetica-Bold'), ('FONTSIZE', (0,0), (-1,0), 8.5),
        ('BOTTOMPADDING', (0,0), (-1,0), 7), ('TOPPADDING', (0,0), (-1,0), 7),
        ('FONTSIZE', (0,1), (-1,n), 9), ('ROWBACKGROUNDS', (0,1), (-1,n), [WHITE, LIGHT_BG]),
        ('LINEBELOW', (0,1), (-1,n), 0.3, ACCENT2), ('TOPPADDING', (0,1), (-1,n), 6), ('BOTTOMPADDING', (0,1), (-1,n), 6),
        ('BACKGROUND', (0,n+1), (-1,n+1), LIGHT_BG), ('LINEABOVE', (0,n+1), (-1,n+1), 1, ACCENT),
        ('TOPPADDING', (0,n+1), (-1,n+1), 8), ('BOTTOMPADDING', (0,n+1), (-1,n+1), 8),
        ('ALIGN', (3,0), (-1,-1), 'RIGHT'), ('LEFTPADDING', (0,0), (-1,-1), 6), ('RIGHTPADDING', (0,0), (-1,-1), 6),
    ]))
    elements.append(t)

    elements.append(Spacer(1, 8*mm))
    out_color = '#c0392b' if total_out > 0 else '#1a8a4a'
    label_text = ('TOTAL WE OWE' if supplier else 'TOTAL OUTSTANDING') if total_out > 0 else 'ACCOUNT STATUS'
    value_text = f"£{total_out:,.2f}" if total_out > 0 else 'FULLY PAID'
    summary = Table([[
        Paragraph(f'<b>{label_text}</b>', normal),
        Paragraph(f"<font color='{out_color}'><b>{value_text}</b></font>", normal_r),
    ]], colWidths=[130*mm, 40*mm])
    summary.setStyle(TableStyle([
        ('BACKGROUND', (0,0), (-1,-1), LIGHT_BG),
        ('LEFTPADDING', (0,0), (-1,-1), 10), ('RIGHTPADDING', (0,0), (-1,-1), 10),
        ('TOPPADDING', (0,0), (-1,-1), 10),  ('BOTTOMPADDING', (0,0), (-1,-1), 10),
    ]))
    elements.append(summary)

    bank_parts = []
    if supplier:       # our bank details don't belong on a statement of what we owe
        co = dict(co, co_bank_name='', co_sort_code='', co_account_number='')
    if co.get('co_bank_name'):      bank_parts.append(('Bank', co['co_bank_name']))
    if co.get('co_sort_code'):      bank_parts.append(('Sort Code', co['co_sort_code']))
    if co.get('co_account_number'): bank_parts.append(('Account No', co['co_account_number']))
    if bank_parts:
        elements.append(Spacer(1, 6*mm))
        elements.append(HRFlowable(width='100%', thickness=0.5, color=ACCENT2))
        elements.append(Spacer(1, 3*mm))
        bw = 170*mm / len(bank_parts)
        bank_tbl = Table([[Paragraph(f"<font color='#888888' size='7'>{k}</font><br/><b>{v}</b>", normal) for k, v in bank_parts]],
                         colWidths=[bw]*len(bank_parts))
        bank_tbl.setStyle(TableStyle([('VALIGN', (0,0), (-1,-1), 'TOP'), ('LEFTPADDING', (0,0), (-1,-1), 0), ('RIGHTPADDING', (0,0), (-1,-1), 0)]))
        elements.append(bank_tbl)

    pdf.build(elements)
    return buf.getvalue()


def generate_labels_pdf(products, code='barcode', show_price=False, start=1, borders=False):
    """A4 sheet of 44 labels: 4 across x 11 down, 48.5 x 25.4 mm, no gaps
    (the standard '44 per sheet' label stock). `start` skips already-used
    labels on a partly used sheet. `code` picks what the barcode encodes:
    'barcode' (falls back to SKU), 'sku' or 'article'."""
    from reportlab.lib.pagesizes import A4
    from reportlab.lib import colors
    from reportlab.lib.units import mm
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.platypus import Paragraph
    from reportlab.graphics.barcode import code128
    from reportlab.pdfgen import canvas as _canvas
    from xml.sax.saxutils import escape as _esc

    buf = io.BytesIO()
    W, H = A4
    COLS, ROWS = 4, 11
    label_w, label_h = 48.5*mm, 25.4*mm
    MARGIN_X = (W - COLS * label_w) / 2          # 8.0 mm
    MARGIN_Y = (H - ROWS * label_h) / 2          # 8.8 mm
    PAD = 1.6*mm
    name_style = ParagraphStyle('ln', fontName='Helvetica-Bold', fontSize=6.5, leading=7.4, alignment=1)

    c = _canvas.Canvas(buf, pagesize=A4)
    c.setTitle('Product labels')
    per_page = COLS * ROWS
    for n, p in enumerate(products):
        slot = n + (start - 1)
        if slot > 0 and slot % per_page == 0:
            c.showPage()
        pos = slot % per_page
        col, row = pos % COLS, pos // COLS
        x = MARGIN_X + col * label_w
        y = H - MARGIN_Y - (row + 1) * label_h
        if borders:
            c.setStrokeColor(colors.HexColor('#c8c8c8')); c.setLineWidth(0.3)
            c.rect(x, y, label_w, label_h)

        top = y + label_h - PAD
        if show_price and p.get('price'):
            c.setFont('Helvetica-Bold', 7.5); c.setFillColor(colors.black)
            c.drawRightString(x + label_w - PAD, top - 7, f"£{float(p['price']):,.2f}")
            name_w = label_w - 2*PAD - 13*mm
        else:
            name_w = label_w - 2*PAD
        para = Paragraph(_esc(str(p.get('name') or '')), name_style)
        nw, nh = para.wrap(name_w, 2 * 7.4 + 1)
        if nh > 2 * 7.4 + 1:                          # keep to two lines
            para = Paragraph(_esc(str(p.get('name') or ''))[:60] + '…', name_style)
            nw, nh = para.wrap(name_w, 2 * 7.4 + 1)
        para.drawOn(c, x + PAD, top - nh)

        if code == 'sku':
            val = str(p.get('sku') or '').strip()
        elif code == 'article':
            val = str(p.get('article') or '').strip()
        else:
            val = str(p.get('barcode') or '').strip() or str(p.get('sku') or '').strip()
        if val:
            avail = label_w - 2*PAD
            bar_h = 9.5*mm
            try:
                bc = code128.Code128(val, barHeight=bar_h, barWidth=0.6, humanReadable=True, fontSize=6)
                if bc.width > avail:                  # squeeze long codes to fit
                    bc = code128.Code128(val, barHeight=bar_h, barWidth=0.6 * avail / bc.width, humanReadable=True, fontSize=6)
                bc.drawOn(c, x + (label_w - bc.width) / 2, y + PAD + 1)
            except Exception:
                c.setFont('Helvetica', 7); c.setFillColor(colors.black)
                c.drawCentredString(x + label_w / 2, y + label_h / 2 - 3*mm, val)
    c.save()
    return buf.getvalue()


def generate_pdf(title, doc, items, doc_type='purchase'):
    from reportlab.lib.pagesizes import A4
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.lib.units import mm
    buf = io.BytesIO()
    pdf = SimpleDocTemplate(buf, pagesize=A4, topMargin=15*mm, bottomMargin=15*mm, leftMargin=20*mm, rightMargin=20*mm)
    styles = getSampleStyleSheet()
    elements = [Paragraph(title, styles['Title']), Spacer(1, 6*mm)]
    meta = [('Customer' if doc_type=='sale' else 'Supplier', doc.get('customer' if doc_type=='sale' else 'supplier','')),
            ('Date', fmt_dmy(doc.get('doc_date',''))), ('Currency', doc.get('currency','GBP')), ('Status', doc.get('status',''))]
    for k, v in meta:
        elements.append(Paragraph(f"<b>{k}:</b> {v}", styles['Normal']))
    elements.append(Spacer(1, 6*mm))
    if doc_type == 'sale':
        hdr = ['Product', 'Qty', 'Unit', 'Price', 'Disc%', 'Subtotal']
        data = [hdr] + [[i['product_name'], f"{i['qty']:g}", i.get('unit',''),
                         f"£{i['price']:,.2f}", f"{i.get('discount_pct',0)}%",
                         f"£{i['qty']*i['price']*(1-i.get('discount_pct',0)/100):,.2f}"] for i in items]
    else:
        hdr = ['Product', 'Qty', 'Unit', 'Unit Cost', 'Subtotal']
        data = [hdr] + [[i['product_name'], f"{i['qty']:g}", i.get('unit',''),
                         f"£{i['price']:,.2f}", f"£{i['qty']*i['price']:,.2f}"] for i in items]
    data.append(['', '', '', 'TOTAL', f"£{doc['total']:,.2f}"])
    t = Table(data, repeatRows=1)
    t.setStyle(TableStyle([
        ('BACKGROUND',(0,0),(-1,0),colors.HexColor('#1a6ef5')), ('TEXTCOLOR',(0,0),(-1,0),colors.white),
        ('FONTNAME',(0,0),(-1,0),'Helvetica-Bold'), ('FONTSIZE',(0,0),(-1,-1),9),
        ('ROWBACKGROUNDS',(0,1),(-1,-2),[colors.white,colors.HexColor('#f5f4f0')]),
        ('GRID',(0,0),(-1,-1),0.5,colors.HexColor('#e8e6df')),
        ('FONTNAME',(0,-1),(-1,-1),'Helvetica-Bold'), ('ALIGN',(1,0),(-1,-1),'RIGHT'), ('PADDING',(0,0),(-1,-1),6),
    ]))
    elements.append(t)
    pdf.build(elements)
    return buf.getvalue()


def generate_excel(title, doc, items, doc_type='purchase', contact=None, company=None):
    import openpyxl
    from openpyxl.styles import Font, PatternFill, Border, Side, Alignment, GradientFill
    from openpyxl.utils import get_column_letter

    CURRENCY_SYM = {'GBP': '£', 'USD': '$', 'EUR': '€', 'PLN': 'zł'}
    sym = CURRENCY_SYM.get(doc.get('currency', 'GBP'), '£')
    co  = company or {}

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = title[:31]

    # ── Styles ────────────────────────────────────────────────────────────────
    DARK   = '1A1A2E'
    LIGHT  = 'F8F8F6'
    ALT    = 'F0EDE8'
    MUTED  = '888888'
    RED    = 'C0392B'
    GREEN  = '1A8A4A'

    def fill(hex_): return PatternFill('solid', fgColor=hex_)
    def border():
        s = Side(style='thin', color='E8E6DF')
        return Border(left=s, right=s, top=s, bottom=s)
    def bottom_border(color='E8E6DF', thick=False):
        s = Side(style='medium' if thick else 'thin', color=color)
        return Border(bottom=s)

    def cell(row, col, value='', bold=False, size=10, color=None, bg=None, align='left', italic=False, num_fmt=None):
        c = ws.cell(row=row, column=col, value=value)
        c.font = Font(bold=bold, size=size, color=color or '000000', italic=italic)
        if bg:   c.fill = fill(bg)
        c.alignment = Alignment(horizontal=align, vertical='center', wrap_text=True)
        if num_fmt: c.number_format = num_fmt
        return c

    # ── Doc type label ────────────────────────────────────────────────────────
    doc_label = 'INVOICE' if doc_type == 'sale' else 'PURCHASE ORDER'
    is_sale   = doc_type == 'sale'

    # ── ROW 1 & 2 will be written AFTER we know num_cols ─────────────────────
    ws.row_dimensions[1].height = 36
    ws.row_dimensions[2].height = 6

    # ── ROW 3-7: FROM (left) + Meta (right) ───────────────────────────────────
    from_lines = []
    for line in filter(None, [co.get('co_address'), co.get('co_address2')]):
        from_lines.append(line)
    addr = ' '.join(filter(None, [co.get('co_city',''), co.get('co_postcode','')]))
    if addr: from_lines.append(addr)
    if co.get('co_country'):  from_lines.append(co['co_country'])
    if co.get('co_vat'):      from_lines.append(f"VAT: {co['co_vat']}")

    meta_rows = [
        ('NUMBER',   doc.get('num', title)),
        ('DATE',     fmt_dmy(doc.get('doc_date', ''))),
    ]
    if is_sale:
        paid_badge = 'PAID' if doc.get('paid') else 'UNPAID'
        meta_rows.append(('STATUS', paid_badge))
    else:
        meta_rows.append(('WAREHOUSE', doc.get('wh_name', '')))
    meta_rows.append(('CURRENCY', doc.get('currency', 'GBP')))

    info_start = 3
    for i, line in enumerate(from_lines[:5]):
        r = info_start + i
        ws.row_dimensions[r].height = 16
        cell(r, 1, line, size=9, color=MUTED)

    for i, (lbl, val) in enumerate(meta_rows):
        r = info_start + i
        ws.row_dimensions[r].height = 16
        # label in col 6, value in col 7 (will adjust after col count known)
        cell(r, 6, lbl, size=7, color=MUTED, bold=True)

    # ── ROW: blank ────────────────────────────────────────────────────────────
    blank_row = info_start + max(len(from_lines[:5]), len(meta_rows)) + 1
    ws.row_dimensions[blank_row].height = 4

    # ── BILL TO / SUPPLIER section ────────────────────────────────────────────
    bt_row = blank_row + 1
    contact_label = 'BILL TO' if is_sale else 'SUPPLIER'
    ws.row_dimensions[bt_row].height = 14
    cell(bt_row, 1, contact_label, size=7, color=MUTED, bold=True)
    ct = contact or {}
    contact_name = ct.get('company') or ct.get('name') or doc.get('customer' if is_sale else 'supplier', '')
    cell(bt_row + 1, 1, contact_name, bold=True, size=10)
    ws.row_dimensions[bt_row + 1].height = 18
    ct_lines = []
    for line in filter(None, [ct.get('address'), ct.get('address2')]):
        ct_lines.append(line)
    city_post = ' '.join(filter(None, [ct.get('city',''), ct.get('postcode','')]))
    if city_post: ct_lines.append(city_post)
    if ct.get('country'):    ct_lines.append(ct['country'])
    if ct.get('vat_number'): ct_lines.append(f"VAT: {ct['vat_number']}")
    for i, line in enumerate(ct_lines):
        r = bt_row + 2 + i
        ws.row_dimensions[r].height = 15
        cell(r, 1, line, size=9, color=MUTED)

    # ── LINE ITEMS TABLE ──────────────────────────────────────────────────────
    items_start = bt_row + 2 + len(ct_lines) + 2

    has_disc = any(item.get('discount_pct', 0) for item in items)
    has_ctns = any((item.get('carton_qty') or 0) > 0 for item in items)

    headers = ['#', 'Description', 'Qty', 'Unit']
    if has_ctns:
        headers += ['Pcs/CTN', 'CTNs']
    headers.append('Unit Price')
    if has_disc:
        headers.append('Disc%')
    headers.append('Amount')
    num_cols = len(headers)

    # Now write banner row (row 1) with dark background across all cols
    for c in range(1, num_cols + 1):
        bc = ws.cell(1, c)
        bc.fill      = fill(DARK)
        bc.font      = Font(size=14, color='FFFFFF')
        bc.alignment = Alignment(vertical='center')
        ws.cell(2, c).fill = fill(DARK)
    # Company name left, doc label right
    ws.cell(1, 1).value = co.get('co_company', 'NEON')
    ws.cell(1, 1).font  = Font(bold=True, size=14, color='FFFFFF')
    ws.cell(1, 1).alignment = Alignment(horizontal='left', vertical='center')
    ws.cell(1, num_cols).value = doc_label
    ws.cell(1, num_cols).font  = Font(bold=True, size=14, color='FFFFFF')
    ws.cell(1, num_cols).alignment = Alignment(horizontal='right', vertical='center')

    # Meta right-side values (col 6 = label, col 7+ = value, capped to num_cols)
    meta_label_col = max(num_cols - 2, 4)
    meta_val_col   = num_cols
    for i, (lbl, val) in enumerate(meta_rows):
        r = info_start + i
        # clear old label cell (col 6 may differ)
        ws.cell(r, 6).value = None
        c_lbl = ws.cell(r, meta_label_col)
        c_lbl.value = lbl
        c_lbl.font  = Font(size=7, bold=True, color=MUTED)
        c_lbl.alignment = Alignment(horizontal='right')
        c_val = ws.cell(r, meta_val_col)
        c_val.value = val
        c_val.font  = Font(size=9, bold=True)
        c_val.alignment = Alignment(horizontal='right')
        if lbl == 'STATUS':
            c_val.font = Font(size=9, bold=True, color=GREEN if val == 'PAID' else RED)

    # Header row
    ws.row_dimensions[items_start].height = 22
    for col, h in enumerate(headers, 1):
        c = ws.cell(items_start, col, h)
        c.font      = Font(bold=True, size=9, color='FFFFFF')
        c.fill      = fill(DARK)
        c.alignment = Alignment(horizontal='right' if col > 2 else 'left', vertical='center')
        c.border    = border()

    # Item rows
    for idx, item in enumerate(items):
        r = items_start + 1 + idx
        ws.row_dimensions[r].height = 18
        row_bg = None if idx % 2 == 0 else ALT
        ctn_qty = item.get('carton_qty') or 0
        d       = item.get('discount_pct', 0) or 0
        line_total = item['qty'] * item['price'] * (1 - d / 100)

        row_vals = [idx + 1, item['product_name'], item['qty'], item.get('unit', '')]
        if has_ctns:
            row_vals.append(int(ctn_qty) if ctn_qty > 0 else '—')
            row_vals.append(round(item['qty'] / ctn_qty, 2) if ctn_qty > 0 else '—')
        row_vals.append(item['price'])
        if has_disc:
            row_vals.append(d)
        row_vals.append(line_total)

        for col, val in enumerate(row_vals, 1):
            c = ws.cell(r, col, val)
            c.font      = Font(size=9)
            c.alignment = Alignment(horizontal='right' if col > 2 else 'left', vertical='center')
            c.border    = border()
            if row_bg:  c.fill = fill(row_bg)
            h_name = headers[col - 1]
            if h_name == 'Unit Price':
                c.number_format = f'"{sym}"#,##0.0000'
            elif h_name == 'Amount':
                c.number_format = f'"{sym}"#,##0.00'
            elif h_name in ('Qty', 'CTNs'):
                c.number_format = '#,##0.###'
            elif h_name == 'Disc%':
                c.number_format = '0.##"%"'

    # ── Totals ────────────────────────────────────────────────────────────────
    def total_row(r, label, value, bold=False, color=None):
        ws.row_dimensions[r].height = 18
        lc = ws.cell(r, num_cols - 1, label)
        vc = ws.cell(r, num_cols, value)
        lc.font = vc.font = Font(bold=bold, size=9, color=color or '000000')
        lc.alignment = Alignment(horizontal='right', vertical='center')
        vc.alignment = Alignment(horizontal='right', vertical='center')
        vc.number_format = f'"{sym}"#,##0.00'
        lc.border = bottom_border()
        vc.border = bottom_border()

    line_sum = sum(i['qty'] * i['price'] * (1 - (i.get('discount_pct') or 0) / 100) for i in items)
    t_row = items_start + len(items) + 2
    ws.row_dimensions[t_row - 1].height = 6  # gap
    total_row(t_row,     'Subtotal',      line_sum)
    t_row += 1
    if doc.get('discount', 0):
        disc_amt = line_sum * doc['discount'] / 100
        total_row(t_row, f"Discount ({doc['discount']:g}%)", -disc_amt, color=RED)
        t_row += 1
    if doc.get('tax_pct', 0):
        total_row(t_row, f"VAT ({doc['tax_pct']:g}%)", doc.get('tax_amount', 0))
        t_row += 1
    # TOTAL row with thick top border
    ws.row_dimensions[t_row].height = 22
    lc = ws.cell(t_row, num_cols - 1, 'TOTAL')
    vc = ws.cell(t_row, num_cols, doc.get('total', 0))
    lc.font = vc.font = Font(bold=True, size=11)
    lc.alignment = Alignment(horizontal='right', vertical='center')
    vc.alignment = Alignment(horizontal='right', vertical='center')
    vc.number_format = f'"{sym}"#,##0.00'
    thick = Side(style='medium', color=DARK)
    lc.border = Border(top=thick, bottom=thick)
    vc.border = Border(top=thick, bottom=thick)
    t_row += 1

    # CTN total
    if has_ctns:
        total_ctns = sum(i['qty'] / i['carton_qty'] for i in items if (i.get('carton_qty') or 0) > 0)
        ws.row_dimensions[t_row].height = 16
        lc = ws.cell(t_row, num_cols - 1, 'Total CTNs')
        vc = ws.cell(t_row, num_cols, round(total_ctns, 2))
        lc.font = vc.font = Font(size=9, color=MUTED)
        lc.alignment = Alignment(horizontal='right'); vc.alignment = Alignment(horizontal='right')
        t_row += 1

    # ── Notes ─────────────────────────────────────────────────────────────────
    if doc.get('notes'):
        t_row += 1
        ws.row_dimensions[t_row].height = 16
        cell(t_row, 1, 'Notes:', bold=True, size=9, color=MUTED)
        cell(t_row, 2, doc['notes'], size=9, color=MUTED)
        t_row += 1

    # ── Bank details ──────────────────────────────────────────────────────────
    bank_parts = []
    if co.get('co_bank_name'):      bank_parts.append(('Bank', co['co_bank_name']))
    if co.get('co_sort_code'):      bank_parts.append(('Sort Code', co['co_sort_code']))
    if co.get('co_account_number'): bank_parts.append(('Account No', co['co_account_number']))
    if bank_parts:
        t_row += 1
        for col_i, (lbl, val) in enumerate(bank_parts):
            ws.row_dimensions[t_row].height = 14
            ws.row_dimensions[t_row + 1].height = 16
            c_lbl = ws.cell(t_row,     col_i * 2 + 1, lbl)
            c_val = ws.cell(t_row + 1, col_i * 2 + 1, val)
            c_lbl.font = Font(size=7, bold=True, color=MUTED)
            c_val.font = Font(size=9, bold=True)

    # ── Column widths ─────────────────────────────────────────────────────────
    col_widths = {
        1: 4,   # #
        2: 36,  # Description
        3: 8,   # Qty
        4: 7,   # Unit
    }
    extra_col = 5
    if has_ctns:
        col_widths[extra_col] = 9   # Pcs/CTN
        col_widths[extra_col + 1] = 8  # CTNs
        extra_col += 2
    col_widths[extra_col] = 13   # Unit Price
    if has_disc:
        col_widths[extra_col + 1] = 7
        col_widths[extra_col + 2] = 13
    else:
        col_widths[extra_col + 1] = 13  # Amount

    for col_i in range(1, num_cols + 1):
        ws.column_dimensions[get_column_letter(col_i)].width = col_widths.get(col_i, 12)

    ws.sheet_view.showGridLines = False

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


# ── Global Search ─────────────────────────────────────────────────────────────

@app.route('/search')
def global_search():
    q = request.args.get('q', '').strip()
    results = {}
    if q:
        like = f'%{q}%'
        with get_db() as db:
            results['products'] = db.execute(
                "SELECT id, sku, article, name, category, unit FROM products "
                "WHERE name ILIKE %s OR sku ILIKE %s OR barcode ILIKE %s OR article ILIKE %s ORDER BY name LIMIT 20",
                (like, like, like, like)
            ).fetchall()

            results['contacts'] = db.execute(
                "SELECT id, name, type, email, phone FROM contacts "
                "WHERE name ILIKE %s OR email ILIKE %s OR phone ILIKE %s ORDER BY name LIMIT 20",
                (like, like, like)
            ).fetchall()

            results['sales'] = db.execute(
                "SELECT s.id, s.num, s.doc_date, s.status, s.total, c.name AS contact_name "
                "FROM sales s LEFT JOIN contacts c ON s.customer_id=c.id "
                "WHERE s.num ILIKE %s OR s.customer ILIKE %s OR c.name ILIKE %s ORDER BY s.doc_date DESC LIMIT 20",
                (like, like, like)
            ).fetchall()

            results['purchases'] = db.execute(
                "SELECT p.id, p.num, p.doc_date, p.status, p.total, c.name AS contact_name "
                "FROM purchases p LEFT JOIN contacts c ON p.supplier_id=c.id "
                "WHERE p.num ILIKE %s OR p.supplier ILIKE %s OR c.name ILIKE %s ORDER BY p.doc_date DESC LIMIT 20",
                (like, like, like)
            ).fetchall()

            results['quotes'] = db.execute(
                "SELECT q.id, q.num, q.doc_date, q.status, q.total, c.name AS contact_name "
                "FROM quotes q LEFT JOIN contacts c ON q.customer_id=c.id "
                "WHERE q.num ILIKE %s OR q.customer ILIKE %s OR c.name ILIKE %s ORDER BY q.doc_date DESC LIMIT 20",
                (like, like, like)
            ).fetchall()

            results['writeoffs'] = db.execute(
                "SELECT w.id, w.num, w.doc_date, w.reason, wh.name AS wh_name "
                "FROM writeoffs w LEFT JOIN warehouses wh ON w.warehouse_id=wh.id "
                "WHERE w.num ILIKE %s OR w.reason ILIKE %s ORDER BY w.doc_date DESC LIMIT 20",
                (like, like)
            ).fetchall()

            results['credit_notes'] = db.execute(
                "SELECT cn.id, cn.num, cn.doc_date, cn.status, cn.total, c.name AS contact_name "
                "FROM credit_notes cn LEFT JOIN contacts c ON cn.customer_id=c.id "
                "WHERE cn.num ILIKE %s OR cn.customer ILIKE %s OR c.name ILIKE %s ORDER BY cn.doc_date DESC LIMIT 20",
                (like, like, like)
            ).fetchall()

            results['debit_notes'] = db.execute(
                "SELECT dn.id, dn.num, dn.doc_date, dn.status, dn.total, c.name AS supplier "
                "FROM debit_notes dn LEFT JOIN contacts c ON dn.supplier_id=c.id "
                "WHERE dn.num ILIKE %s OR c.name ILIKE %s ORDER BY dn.doc_date DESC LIMIT 20",
                (like, like)
            ).fetchall()

            results['transactions'] = db.execute(
                'SELECT t.id, t.doc_date, t.type, t.amount, t."desc" AS notes, c.name AS contact_name '
                'FROM transactions t LEFT JOIN contacts c ON t.contact_id=c.id '
                'WHERE t.type ILIKE %s OR t."desc" ILIKE %s OR c.name ILIKE %s ORDER BY t.doc_date DESC LIMIT 20',
                (like, like, like)
            ).fetchall()

            results['warehouses'] = db.execute(
                "SELECT id, name, location FROM warehouses WHERE name ILIKE %s OR location ILIKE %s LIMIT 10",
                (like, like)
            ).fetchall()

    total = sum(len(v) for v in results.values())
    return render_template('search.html', q=q, results=results, total=total)


# ── API ───────────────────────────────────────────────────────────────────────

@app.route('/api/stock/<int:pid>/<int:wid>')
def api_stock(pid, wid):
    with get_db() as db:
        row = db.execute("SELECT qty FROM stock WHERE product_id=%s AND warehouse_id=%s", (pid, wid)).fetchone()
    return jsonify({'qty': row['qty'] if row else 0})


@app.route('/api/product/<int:pid>')
def api_product(pid):
    with get_db() as db:
        p = db.execute("SELECT * FROM products WHERE id=%s", (pid,)).fetchone()
        if not p: return jsonify({})
        stock = {str(r['warehouse_id']): r['qty'] for r in db.execute("SELECT warehouse_id,qty FROM stock WHERE product_id=%s", (pid,)).fetchall()}
    return jsonify({**dict(p), 'stock': stock})


@app.route('/api/products/<int:pid>/sales-history')
def api_product_sales_history(pid):
    """F6 popup: who bought this product, when, how many and at what price."""
    try:
        cust_id = int(request.args.get('customer_id') or 0)
    except ValueError:
        cust_id = 0
    with get_db() as db:
        prod, stock, rows = db.batch(
            ("SELECT id, name, sku, article, unit, price, cost, carton_qty FROM products WHERE id=%s", [pid]),
            ("SELECT COALESCE(SUM(qty), 0) AS q FROM stock WHERE product_id=%s", [pid]),
            ("""SELECT s.id AS sale_id, s.num, s.doc_date, s.status, s.discount AS sale_disc,
                       s.customer_id, COALESCE(NULLIF(c.company,''), NULLIF(s.customer,''), c.name, '—') AS customer,
                       si.qty, si.price, COALESCE(si.discount_pct, 0) AS line_disc
                FROM sale_items si
                JOIN sales s ON s.id = si.sale_id
                LEFT JOIN contacts c ON c.id = s.customer_id
                WHERE si.product_id = %s AND s.status <> 'cancelled' AND s.archived = 0
                ORDER BY s.doc_date DESC, s.id DESC
                LIMIT 300""", [pid]))
    if not prod:
        return jsonify({'error': 'Product not found'}), 404
    p = prod[0]
    out, total_qty, total_val, customers = [], 0.0, 0.0, set()
    for r in rows:
        qty = r['qty'] or 0
        price = r['price'] or 0
        net = price * (1 - (r['line_disc'] or 0) / 100) * (1 - (r['sale_disc'] or 0) / 100)
        total_qty += qty
        total_val += qty * net
        customers.add(r['customer'])
        out.append({'sale_id': r['sale_id'], 'num': r['num'], 'date': r['doc_date'], 'status': r['status'],
                    'customer': r['customer'], 'customer_id': r['customer_id'],
                    'qty': qty, 'price': price, 'net': round(net, 4), 'total': round(qty * net, 2),
                    'mine': bool(cust_id and r['customer_id'] == cust_id)})
    mine = [r for r in out if r['mine']]
    return jsonify({
        'product': {'id': p['id'], 'name': p['name'], 'sku': p['sku'] or '', 'article': p.get('article') or '', 'unit': p['unit'] or 'pcs',
                    'price': p['price'] or 0, 'cost': p['cost'] or 0, 'carton_qty': p['carton_qty'] or 0,
                    'stock': stock[0]['q'] if stock else 0},
        'rows': out,
        'summary': {'times': len(out), 'qty': total_qty, 'customers': len(customers),
                    'avg_price': (total_val / total_qty) if total_qty else 0,
                    'last_date': out[0]['date'] if out else None, 'last_price': out[0]['net'] if out else None},
        'customer': ({'times': len(mine), 'qty': sum(r['qty'] for r in mine),
                      'last_date': mine[0]['date'], 'last_price': mine[0]['net'], 'name': mine[0]['customer']}
                     if mine else ({'times': 0} if cust_id else None)),
    })


@app.route('/api/contact/<int:cid>')
def api_customer(cid):
    with get_db() as db:
        c = db.execute("SELECT * FROM contacts WHERE id=%s", (cid,)).fetchone()
    return jsonify(dict(c) if c else {})


@app.route('/api/search')
def api_search():
    q = request.args.get('q', '').strip()
    if len(q) < 2:
        return jsonify([])
    like = f'%{q}%'
    out = []
    with get_db() as db:
        for r in db.execute(
            "SELECT id, name, sku, article, category FROM products WHERE name ILIKE %s OR sku ILIKE %s OR barcode ILIKE %s OR article ILIKE %s ORDER BY name LIMIT 5",
            (like, like, like, like)
        ).fetchall():
            out.append({'type': 'Product', 'label': r['name'], 'sub': ' · '.join(x for x in (r['sku'], r['article']) if x) or r['category'] or '', 'url': url_for('edit_product', pid=r['id'])})

        for r in db.execute(
            "SELECT id, name, company, type FROM contacts WHERE name ILIKE %s OR company ILIKE %s OR phone ILIKE %s OR email ILIKE %s ORDER BY name LIMIT 5",
            (like, like, like, like)
        ).fetchall():
            display = r['company'] or r['name']
            sub = r['type'].capitalize()
            if r['company'] and r['name'] and r['name'] != r['company']:
                sub = f"{r['name']} · {sub}"
            out.append({'type': 'Contact', 'label': display, 'sub': sub, 'url': url_for('view_customer', cid=r['id'])})

        for r in db.execute(
            "SELECT s.id, s.num, COALESCE(NULLIF(c.company,''), s.customer, c.name) AS cust "
            "FROM sales s LEFT JOIN contacts c ON c.id=s.customer_id "
            "WHERE s.num ILIKE %s OR s.customer ILIKE %s OR c.name ILIKE %s OR c.company ILIKE %s "
            "ORDER BY s.doc_date DESC LIMIT 5",
            (like, like, like, like)
        ).fetchall():
            out.append({'type': 'Sale', 'label': r['num'], 'sub': r['cust'] or '', 'url': url_for('view_sale', sid=r['id'])})

        for r in db.execute(
            "SELECT p.id, p.num, COALESCE(NULLIF(c.company,''), p.supplier, c.name) AS sup "
            "FROM purchases p LEFT JOIN contacts c ON c.id=p.supplier_id "
            "WHERE p.num ILIKE %s OR p.supplier ILIKE %s OR c.name ILIKE %s OR c.company ILIKE %s "
            "ORDER BY p.doc_date DESC LIMIT 4",
            (like, like, like, like)
        ).fetchall():
            out.append({'type': 'Purchase', 'label': r['num'], 'sub': r['sup'] or '', 'url': url_for('view_purchase', pid=r['id'])})

        for r in db.execute(
            "SELECT q.id, q.num, COALESCE(NULLIF(c.company,''), q.customer, c.name) AS cust "
            "FROM quotes q LEFT JOIN contacts c ON c.id=q.customer_id "
            "WHERE q.num ILIKE %s OR q.customer ILIKE %s OR c.name ILIKE %s OR c.company ILIKE %s "
            "ORDER BY q.doc_date DESC LIMIT 3",
            (like, like, like, like)
        ).fetchall():
            out.append({'type': 'Quote', 'label': r['num'], 'sub': r['cust'] or '', 'url': url_for('view_quote', qid=r['id'])})

    return jsonify(out)


init_db()


def _payment_reminder_worker():
    """Background daemon thread — sends payment reminders once per week.
    Sleeps until the next run is due (checking at most every 6 hours) rather
    than polling hourly, so Neon's database can go to sleep when idle."""
    time.sleep(90)  # Let gunicorn fully start before first check
    while True:
        wait = 6 * 3600
        try:
            with get_db() as db:
                if _post_recurring(db):
                    db.commit()
            s = get_settings()
            if s.get('reminder_enabled', '1') == '1':
                last_run = s.get('reminder_last_run', '')
                threshold = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d %H:%M:%S')
                if not last_run or last_run < threshold:
                    now_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    # Atomic claim — prevents double-fire across gunicorn workers
                    with get_db() as db:
                        cur = db.execute(
                            "UPDATE settings SET value=%s WHERE key='reminder_last_run' AND (value='' OR value<%s)",
                            (now_str, threshold)
                        )
                    if cur.rowcount > 0:
                        send_payment_reminders()
                    last_run = now_str
                try:   # sleep until the next weekly run is due (at least 5 min, at most 6 h)
                    due = datetime.strptime(last_run, '%Y-%m-%d %H:%M:%S') + timedelta(days=7)
                    wait = max(300, min(wait, (due - datetime.now()).total_seconds() + 60))
                except (TypeError, ValueError):
                    pass
        except Exception as e:
            app.logger.error(f'_payment_reminder_worker: {e}')
            wait = 3600
        time.sleep(wait)


REMINDER_WORKER_ENABLED = os.environ.get('ENABLE_PAYMENT_REMINDERS', '1') == '1'
if REMINDER_WORKER_ENABLED:
    threading.Thread(target=_payment_reminder_worker, daemon=True).start()


# No database keep-alive: Neon suspends its compute after ~5 idle minutes
# (saving free-plan compute hours). The pool's dead-connection retry in
# _Db.execute() reconnects transparently; the first page after a quiet spell
# just takes about a second longer while Neon wakes up.


if __name__ == '__main__':
    app.run(host='0.0.0.0', debug=True, port=5001)
