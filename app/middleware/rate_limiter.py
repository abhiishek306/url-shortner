import logging

from fastapi import Request
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError
from starlette.middleware.base import BaseHTTPMiddleware

from app.core.client_ip import get_client_ip
from app.core.config import get_settings


logger = logging.getLogger(__name__)
settings = get_settings()


class RateLimitMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        if request.url.path.startswith("/ws") or request.url.path == "/health":
            return await call_next(request)

        if settings.log_forwarded_for_header:
            forwarded_for = request.headers.get("x-forwarded-for")
            logger.warning(
                "Forwarded IP diagnostic path=%s x-forwarded-for=%r",
                request.url.path,
                forwarded_for[:256] if forwarded_for else None,
            )

        limiter = request.app.state.rate_limiter
        try:
            allowed, remaining, retry_after = await limiter.is_allowed(get_client_ip(request))
        except RedisError:
            logger.warning("Redis rate limiter unavailable; allowing request", exc_info=True)
            return await call_next(request)

        if not allowed:
            return JSONResponse(
                status_code=429,
                content={
                    "detail": "Rate limit exceeded",
                    "retry_after_seconds": retry_after,
                },
                headers={
                    "Retry-After": str(retry_after),
                    "X-RateLimit-Remaining": str(remaining),
                },
            )

        response = await call_next(request)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        return response
