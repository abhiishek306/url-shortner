from fastapi import Request

from app.core.config import get_settings


settings = get_settings()


def get_client_ip(request: Request) -> str:
    forwarded_for = request.headers.get("x-forwarded-for")
    if forwarded_for:
        forwarded_ips = forwarded_for.split(",")
        position = 0 if settings.forwarded_for_ip_position == "first" else -1
        trusted_ip = forwarded_ips[position].strip()
        if trusted_ip:
            return trusted_ip
    return request.client.host if request.client else "unknown"
