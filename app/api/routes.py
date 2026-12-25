import logging
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import RedirectResponse
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_current_user_id
from app.core.config import get_settings
from app.core.security import create_access_token
from app.db.models import URL, User
from app.db.session import get_db
from app.schemas.url import CreateShortURLRequest, RedirectCachePayload, ShortURLResponse
from app.services.analytics_service import enqueue_click_event
from app.services.url_service import create_short_url, get_redirect_payload, mark_url_deleted

settings = get_settings()
logger = logging.getLogger(__name__)
api_router = APIRouter(prefix="/api/v1", tags=["urls"])
public_router = APIRouter(tags=["redirect"])


@api_router.get("/urls", response_model=list[ShortURLResponse])
async def list_urls(
    db: AsyncSession = Depends(get_db),
    user_id: int = Depends(get_current_user_id),
):
    stmt = select(URL).where(URL.user_id == user_id).order_by(URL.created_at.desc()).limit(20)
    result = await db.execute(stmt)
    urls = result.scalars().all()

    return [
        ShortURLResponse(
            id=url.id,
            short_id=url.short_id,
            short_url=f"{settings.short_domain.rstrip('/')}/{url.short_id}",
            original_url=url.original_url,
            created_at=url.created_at,
            expires_at=url.expires_at,
            click_count=url.click_count,
        )
        for url in urls
    ]


@api_router.delete("/urls/{url_id}", status_code=204)
async def delete_url(
    url_id: int,
    request: Request,
    db: AsyncSession = Depends(get_db),
    user_id: int = Depends(get_current_user_id),
):
    url = await db.get(URL, url_id)
    if not url or url.user_id != user_id:
        raise HTTPException(status_code=404, detail="URL not found")

    await db.delete(url)
    await db.commit()
    await mark_url_deleted(request.app.state.redis, url.short_id)
    return None


@api_router.post("/urls", response_model=ShortURLResponse, status_code=201)
async def create_url(
    payload: CreateShortURLRequest,
    request: Request,
    db: AsyncSession = Depends(get_db),
    user_id: int = Depends(get_current_user_id),
):
    url = await create_short_url(db, user_id=user_id, original_url=str(payload.original_url), expires_at=payload.expires_at)

    cache_payload = RedirectCachePayload(
        url_id=url.id,
        user_id=url.user_id,
        original_url=url.original_url,
        expires_at=url.expires_at,
    )
    try:
        await request.app.state.redis.setex(
            f"url:{url.short_id}",
            settings.cache_ttl_seconds,
            cache_payload.model_dump_json(),
        )
    except RedisError:
        logger.warning(
            "Redis cache write failed for new URL %s; PostgreSQL remains authoritative",
            url.short_id,
            exc_info=True,
        )

    return ShortURLResponse(
        id=url.id,
        short_id=url.short_id,
        short_url=f"{settings.short_domain.rstrip('/')}/{url.short_id}",
        original_url=url.original_url,
        created_at=url.created_at,
        expires_at=url.expires_at,
        click_count=url.click_count,
    )


@api_router.post("/auth/guest", description="Create a new guest identity for this browser.")
async def issue_guest_token(db: AsyncSession = Depends(get_db)):
    guest_user = User(email=f"guest-{uuid4().hex}@example.invalid")
    db.add(guest_user)
    await db.flush()
    await db.commit()

    token = create_access_token(subject=guest_user.id)
    return {
        "access_token": token,
        "token_type": "bearer",
        "user_id": guest_user.id,
        "expires_in": settings.jwt_expire_minutes * 60,
    }


@public_router.get("/{short_id}", status_code=302)
async def redirect_short_url(short_id: str, request: Request, db: AsyncSession = Depends(get_db)):
    cache_payload, cache_hit = await get_redirect_payload(db, request.app.state.redis, short_id)
    if not cache_payload:
        raise HTTPException(status_code=404, detail="Short URL not found")

    try:
        await enqueue_click_event(
            short_id=short_id,
            url_id=cache_payload.url_id,
            user_id=cache_payload.user_id,
            request=request,
            redis_client=request.app.state.redis,
        )
    except RedisError:
        logger.warning("Unable to enqueue click analytics for %s; redirecting anyway", short_id, exc_info=True)
    return RedirectResponse(
        url=cache_payload.original_url,
        status_code=302,
        headers={"X-URL-Cache": "HIT" if cache_hit else "MISS"},
    )
