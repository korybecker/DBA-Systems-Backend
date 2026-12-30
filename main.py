from __future__ import annotations

from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import asyncio
import asyncpg
import logging
import os
import sys

# Windows dev shells run the cp1252 locale, where the emoji log markers used
# across services (login success/failure, seed banners) crash with
# UnicodeEncodeError the moment stdout is redirected to a file (dev launcher,
# CI). Reconfigure to UTF-8 with lossy replacement - the same pattern the
# test suite applies - so the app survives any output sink. Production
# (Render, UTF-8 locale) is unaffected.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")


from pathlib import Path

from auth.router import router as auth_router, bearer_scheme
from auth.service import SECRET_KEY, ALGORITHM
from db.connection import init_database, get_db_context, DATABASE_URL
from db.environment import DatabaseEnvironmentError, assert_safe_database_environment
from db.seed import seed_operators_if_empty, seed_expense_items
from db.demo_seed import seed_demo_tenant
from leads.router import router as leads_router
from loi.router import router as loi_router
from agents.router import router as agents_router
from dashboard.router import router as dashboard_router
from communications.router import router as communications_router
from calls.router import router as calls_router
from callbacks.router import router as callbacks_router
from post_call.router import router as post_call_router
from prospects.router import router as prospects_router
from app_calendar.router import router as calendar_router
from markets.router import router as markets_router
from events.router import router as events_router
from twilio_integration.router import router as twilio_router
from dialer.router import router as dialer_router
from documenso.router import router as documenso_router
from analytics.router import router as analytics_router
from organizations.router import router as organizations_router
from lists.router import router as lists_router
from lists.membership_router import router as campaign_memberships_router
from admin.router import router as admin_router
from billing.router import router as billing_router
from apikeys.router import router as apikeys_router
from documents.router import router as documents_router
from buyers.router import router as buyers_router
from notifications.router import router as notifications_router
from reports.router import router as reports_router
from sms.router import router as sms_router
from sms.service import backfill_unknown_agent_conversations
from facebook_leads.router import router as facebook_leads_router
from marketing.router import router as marketing_router
from sourcing.router import router as sourcing_router
from academy.router import router as academy_router
from relationships.router import router as relationships_router
from inventory.router import router as inventory_router
from work.router import router as work_router
from workspaces.router import router as workspaces_router


# Global database pool for the app
_app_db: asyncpg.Pool = None

logger = logging.getLogger("dba.main")


def validate_required_config() -> None:
    """
    P3-2: fail fast at startup when security-critical configuration is
    missing, instead of failing late at first request (or worse, running
    with None keys). Integration keys warn loudly instead — mock/log-only
    modes are deliberate for local development.
    """
    missing = []
    if not SECRET_KEY:
        missing.append("SECRET_KEY")
    if not ALGORITHM:
        missing.append("ALGORITHM")
    if not DATABASE_URL:
        missing.append("DATABASE_URL")
    if not (os.getenv("APP_ENV") or os.getenv("ENVIRONMENT")):
        missing.append("APP_ENV")
    if missing:
        raise RuntimeError(
            "Missing required environment variables: "
            + ", ".join(missing)
            + ". Set them in the environment (Render dashboard / .env) before starting."
        )

    try:
        # Startup runs migrations + idempotent seeds; fail closed unless the
        # environment is explicitly identified and the database target is safe
        # (and production writes are explicitly confirmed).
        assert_safe_database_environment("migrate")
    except DatabaseEnvironmentError as exc:
        raise RuntimeError(f"Unsafe database environment configuration: {exc}") from exc

    if len(SECRET_KEY) < 32:
        # [WARNING] tag is ASCII-only: the warning-triangle emoji's UTF-8
        # bytes are undecodable under the Windows cp1252 locale and break
        # tooling that reads sources with the default encoding (Semgrep MCP).
        logger.warning("[WARNING] SECRET_KEY is shorter than 32 bytes — use a longer random secret (RFC 7518).")

    for var in ("TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_API_KEY",
                "TWILIO_API_SECRET", "TWILIO_TWIML_APP_SID"):
        if not os.getenv(var):
            logger.warning("[WARNING] %s not set — Twilio features will fail at request time.", var)

    if not os.getenv("DOCUMENSO_API_KEY"):
        logger.warning("[WARNING] DOCUMENSO_API_KEY not set — Documenso runs in MOCK mode; no envelopes will be dispatched.")
    if not (os.getenv("RESEND_API_KEY") or os.getenv("NEXT_PRIVATE_RESEND_API_KEY")):
        logger.warning("[WARNING] RESEND_API_KEY not set — draft-offer emails are log-only (mock mode).")
    if not (os.getenv("R2_ACCESS_KEY_ID") and os.getenv("R2_SECRET_ACCESS_KEY") and os.getenv("R2_BUCKET")):
        logger.warning("[WARNING] R2 credentials not set — signed contracts are archived to the in-memory mock store only; GET /api/documents/{id}/pdf will not serve real files.")
    if not os.getenv("R2_BUCKET_AD"):
        logger.warning("[WARNING] R2_BUCKET_AD not set — Meta ad-creative assets resolve to the in-memory mock store; GET /api/leads/{id}/ad-creative will 404.")

    # Marketing test safety: when on, real sends are blocked and only the
    # single-recipient Send test path dispatches.
    if (os.getenv("MARKETING_TEST_MODE", "") or "").strip().lower() in ("1", "true", "yes", "on"):
        logger.info("[INFO] MARKETING_TEST_MODE is ON — marketing real sends are blocked; use Send test (emails only the configured/entered test address).")

    # Meta/Facebook Lead Ads (A-series). Signature verification is skipped when
    # FACEBOOK_APP_SECRET is unset; the handshake fails closed (500) when
    # FACEBOOK_VERIFY_TOKEN is unset. Both are production-only.
    if not os.getenv("FACEBOOK_APP_SECRET"):
        logger.warning("[WARNING] FACEBOOK_APP_SECRET not set — Facebook lead webhooks are accepted without signature verification (mock/dev mode).")
    if not os.getenv("FACEBOOK_VERIFY_TOKEN"):
        logger.warning("[WARNING] FACEBOOK_VERIFY_TOKEN not set — the Facebook webhook verification handshake fails closed (500).")
    if not os.getenv("FACEBOOK_ACCESS_TOKEN"):
        logger.warning("[WARNING] FACEBOOK_ACCESS_TOKEN not set — Facebook lead retrieval runs in MOCK mode; no leads are fetched from the Graph API.")
    if not os.getenv("META_AD_ACCOUNT_ID"):
        logger.warning("[WARNING] META_AD_ACCOUNT_ID not set — Meta ad-spend tracking runs in MOCK mode; the Billing page omits Meta costs.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _app_db

    # §8.1: the one logging configuration for the process. Before this, module
    # loggers emitted nothing structured and startup diagnostics used print.
    # Configured first so validate_required_config's warnings are captured.
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    validate_required_config()

    await init_database()
    
    async with get_db_context() as db:
        await seed_operators_if_empty(db)
        # Idempotent (ON CONFLICT DO NOTHING): safe to run on every startup,
        # and runs after init_database() so migration 009's table exists.
        await seed_expense_items(db)
        # Read-only demo tenant: dummy fixtures + demo operator in an isolated
        # organization flagged is_demo=1. Idempotent, best-effort (a seed
        # failure must never block the real app from starting).
        try:
            await seed_demo_tenant(db)
        except Exception:
            logger.exception("Demo tenant seed failed")
        # Idempotent repair for existing Unknown SMS threads that are replies
        # from directory agents (call history + message hints). Best-effort:
        # a failure must never block startup.
        try:
            sms_backfill = await backfill_unknown_agent_conversations(db)
            if sms_backfill["updated"]:
                logger.info(
                    "Backfilled %d unknown SMS conversation(s) to directory agents",
                    sms_backfill["updated"],
                )
        except Exception:
            logger.exception("Unknown SMS directory-agent backfill failed")
    
    # Create a persistent connection pool for the app
    _app_db = await asyncpg.create_pool(
        dsn=DATABASE_URL,
        statement_cache_size=0,  # <--- FIX: Prevents InvalidSQLStatementNameError with PgBouncer
        ssl=os.getenv("DB_SSL", "require"),  # P3-5: TLS by default; DB_SSL=disable for local Postgres
    )
    
    app.state.db = _app_db

    # §4: eagerly construct the Twilio singleton once so concurrent first
    # requests can never race the unlocked lazy init in get_twilio_service().
    # Mock tolerance: construction succeeds without credentials (mock mode),
    # but a failure must never block startup — the lazy path still works.
    from twilio_integration.service import get_twilio_service

    try:
        get_twilio_service()
    except Exception:
        logger.exception(
            "[WARNING] Twilio service eager init failed — falling back to lazy init."
        )
    
    outputs_dir = Path(__file__).parent.parent / "outputs"
    outputs_dir.mkdir(parents=True, exist_ok=True)
    app.state.outputs_dir = str(outputs_dir)

    # Phase 2C: lightweight, idempotent overdue callback processor. Controlled
    # by CALLBACK_OVERDUE_WORKER_ENABLED; the same processor is exposed through
    # scripts/process_callback_overdue.py for external scheduling.
    overdue_task = None
    try:
        from callbacks.service import (
            CallbackService,
            overdue_worker_enabled,
            overdue_worker_interval_seconds,
        )

        if overdue_worker_enabled():
            async def _overdue_loop():
                while True:
                    await asyncio.sleep(overdue_worker_interval_seconds())
                    try:
                        async with get_db_context() as worker_conn:
                            await CallbackService(worker_conn).process_overdue_callbacks()
                    except Exception:
                        logger.exception("Overdue callback worker pass failed")

            overdue_task = asyncio.create_task(_overdue_loop())
            app.state.callback_overdue_task = overdue_task
    except Exception:
        logger.exception("Failed to start overdue callback worker")

    # Phase 2E: idempotent response-obligation / commitment overdue worker.
    # Only active while SMS_RESPONSE_WORKFLOW_ENABLED is on (local QA/test).
    sms_overdue_task = None
    try:
        from sms.response import (
            SmsResponseOverdueWorker,
            response_overdue_worker_enabled,
            response_overdue_worker_interval_seconds,
        )

        if response_overdue_worker_enabled():
            async def _sms_overdue_loop():
                while True:
                    await asyncio.sleep(response_overdue_worker_interval_seconds())
                    try:
                        async with get_db_context() as worker_conn:
                            await SmsResponseOverdueWorker(worker_conn).process_overdue()
                    except Exception:
                        logger.exception("Overdue SMS response worker pass failed")

            sms_overdue_task = asyncio.create_task(_sms_overdue_loop())
            app.state.sms_overdue_task = sms_overdue_task
    except Exception:
        logger.exception("Failed to start overdue SMS response worker")

    yield

    for task in (overdue_task, sms_overdue_task):
        if task is not None:
            task.cancel()
            try:
                await task
            except BaseException:
                pass
    if _app_db:
        await _app_db.close()


app = FastAPI(
    title="Acquisition & Offer Engine",
    description="Stage 1: Real Estate Wholesaling CRM and Automation Tool",
    version="1.0.0",
    lifespan=lifespan,
)

@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    """
    Security response headers (P2-2, ASVS V14.4) plus the Private Network
    Access header.

    PNA is scoped to the ingest webhook: it exists so the listing-scraper
    bookmarklet
    (public origin) can reach a *local* dev backend (private address) during
    development. The production Render backend is a public address, where PNA
    never applies — so the header is no longer stamped on every response.
    """
    response = await call_next(request)

    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"

    # CSP for a JSON API. Skipped on the LOI download route, the signed-
    # contract PDF route, and the offer preview route: inline PDF previews
    # render in the browser's PDF viewer, which a restrictive CSP can break.
    path = request.url.path
    if not path.startswith("/api/loi/") and not (
        path.startswith("/api/documents/") and path.endswith("/pdf")
    ) and not (
        path.startswith("/api/marketing/") and path.endswith("/document")
    ) and path != "/api/documenso/preview-offer":
        response.headers["Content-Security-Policy"] = "default-src 'none'; frame-ancestors 'none'"

    if request.url.path.startswith("/api/webhook/ingest"):
        response.headers["Access-Control-Allow-Private-Network"] = "true"

    return response

# 2. Standard CORS Middleware
# P2-3: explicit method/header allowlists instead of wildcards, and
# credentials disabled — the SPA is same-origin (Vercel rewrite) and the
# bookmarklet authenticates via the Authorization Bearer API key, so no
# cross-origin flow uses browser credentials (cookies).
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://localhost:3000",
        "https://app.drivenbyassets.com",
        # Main website (www.drivenbyassets.com) — hosts the public buyer and
        # agent self-signup forms that POST to /api/buyers/signup and
        # /api/agents/signup (P2-3).
        "https://www.drivenbyassets.com",
        "https://drivenbyassets.com",
        # Listing-scraper bookmarklet origins (operator-initiated, one listing
        # per click). Apex + www are both listed because portal redirects can
        # land on either host.
        "https://www.zillow.com",
        "https://zillow.com",
        "https://www.realtor.com",
        "https://realtor.com",
        "https://www.homes.com",
        "https://homes.com",
        "https://www.trulia.com",
        "https://trulia.com",
        "https://www.redfin.com",
        "https://redfin.com",
    ],
    allow_origin_regex=r"https://(.*\.zillow\.com|.*\.realtor\.com|.*\.homes\.com|.*\.trulia\.com|.*\.redfin\.com|.*\.vercel\.app)",
    allow_credentials=False,
    allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "X-Ingest-Secret"],
)

from fastapi.exceptions import RequestValidationError

@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    errors = []
    for error in exc.errors():
        errors.append({
            "field": ".".join(str(loc) for loc in error["loc"]),
            "message": error["msg"]
        })
    
    return JSONResponse(
        status_code=422,
        content={
            "type": "https://dba-system.example.com/errors/validation",
            "title": "Input Validation Failed",
            "status": 422,
            "detail": "Request body contains invalid fields.",
            "instance": str(request.url.path),
            "errors": errors
        }
    )

app.include_router(auth_router)
app.include_router(leads_router)
app.include_router(loi_router)
app.include_router(agents_router)
app.include_router(dashboard_router)
app.include_router(communications_router)
app.include_router(calls_router)
app.include_router(callbacks_router)
app.include_router(post_call_router)
app.include_router(prospects_router)
app.include_router(calendar_router)
app.include_router(markets_router)
app.include_router(events_router)
app.include_router(twilio_router)
app.include_router(dialer_router)
app.include_router(documenso_router)
app.include_router(analytics_router)
app.include_router(organizations_router)
app.include_router(lists_router)
app.include_router(campaign_memberships_router)
app.include_router(admin_router)
app.include_router(billing_router)
app.include_router(apikeys_router)
app.include_router(documents_router)
app.include_router(buyers_router)
app.include_router(notifications_router)
app.include_router(reports_router)
app.include_router(sms_router)
app.include_router(facebook_leads_router)
app.include_router(marketing_router)
app.include_router(sourcing_router)
app.include_router(academy_router)
app.include_router(relationships_router)
app.include_router(inventory_router)
app.include_router(work_router)
app.include_router(workspaces_router)
from deals.router import router as deals_router
app.include_router(deals_router)
from timeline.router import router as timeline_router
app.include_router(timeline_router)
from commitments.router import router as commitments_router
app.include_router(commitments_router)
from handoffs.router import router as handoffs_router
app.include_router(handoffs_router)
from deal_workflow.router import router as deal_workflow_router
app.include_router(deal_workflow_router)

@app.get("/")
async def root():
    return {"status": "ok", "service": "Acquisition & Offer Engine"}

def get_secret_key() -> str:
    return SECRET_KEY

def get_algorithm() -> str:
    return ALGORITHM
