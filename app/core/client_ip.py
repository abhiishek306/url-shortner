from fastapi import Request


def get_client_ip(request: Request) -> str:
    forwarded_for = request.headers.get("x-forwarded-for")
    if forwarded_for:
        trusted_ip = forwarded_for.split(",")[-1].strip()
        if trusted_ip:
            return trusted_ip
    return request.client.host if request.client else "unknown"
