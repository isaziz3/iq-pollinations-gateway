import os
import asyncio
from typing import Any

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

UPSTREAM_BASE_URL = os.getenv("UPSTREAM_BASE_URL", "https://text.pollinations.ai/openai").rstrip("/")
UPSTREAM_MODEL = os.getenv("UPSTREAM_MODEL", "openai-fast")
UPSTREAM_API_KEY = os.getenv("UPSTREAM_API_KEY", "").strip()
GATEWAY_API_KEY = os.getenv("GATEWAY_API_KEY", "").strip()
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))
RETRY_DELAYS = [1, 2, 4, 8, 12]
PORT = int(os.getenv("PORT", "7860"))

app = FastAPI(title="IQ Pollinations Gateway")


def _auth_ok(request: Request) -> bool:
    if not GATEWAY_API_KEY:
        return True
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        return auth.split(" ", 1)[1].strip() == GATEWAY_API_KEY
    return request.headers.get("x-api-key", "") == GATEWAY_API_KEY


def _upstream_headers(request: Request) -> dict[str, str]:
    headers = {"content-type": "application/json", "accept": request.headers.get("accept", "application/json")}
    if UPSTREAM_API_KEY:
        headers["authorization"] = f"Bearer {UPSTREAM_API_KEY}"
    return headers


def _normalize_chat_body(body: dict[str, Any]) -> dict[str, Any]:
    out = dict(body)
    if not out.get("model"):
        out["model"] = UPSTREAM_MODEL
    return out


@app.get("/")
async def root():
    return {"ok": True, "service": "IQ Pollinations Gateway", "upstream": UPSTREAM_BASE_URL, "model": UPSTREAM_MODEL}


@app.get("/health")
async def health():
    return {"ok": True}


@app.get("/v1/models")
async def models(request: Request):
    if not _auth_ok(request):
        return JSONResponse({"error": {"message": "Unauthorized", "code": "unauthorized"}}, status_code=401)
    url = UPSTREAM_BASE_URL.replace("/openai", "") + "/models"
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            r = await client.get(url, headers=_upstream_headers(request))
            if r.status_code < 400:
                return Response(content=r.content, status_code=r.status_code, media_type=r.headers.get("content-type", "application/json"))
    except Exception:
        pass
    return {"object": "list", "data": [{"id": UPSTREAM_MODEL, "object": "model", "owned_by": "pollinations-gateway"}]}


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    if not _auth_ok(request):
        return JSONResponse({"error": {"message": "Unauthorized", "code": "unauthorized"}}, status_code=401)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": {"message": "Invalid JSON body", "code": "bad_request"}}, status_code=400)

    body = _normalize_chat_body(body if isinstance(body, dict) else {})
    stream = bool(body.get("stream"))
    url = UPSTREAM_BASE_URL
    if not url.endswith("/chat/completions"):
        url = url + "/chat/completions"

    headers = _upstream_headers(request)
    if stream:
        headers["accept"] = "text/event-stream"

    last_err: str | None = None
    last_status = 502
    for attempt in range(MAX_RETRIES):
        try:
            client = httpx.AsyncClient(timeout=None)
            req = client.build_request("POST", url, headers=headers, json=body)
            resp = await client.send(req, stream=stream)
            if resp.status_code >= 400:
                err_text = (await resp.aread()).decode("utf-8", errors="ignore")[:500]
                await resp.aclose()
                await client.aclose()
                last_err = err_text or f"upstream {resp.status_code}"
                last_status = resp.status_code
                if resp.status_code in (429, 500, 502, 503, 504) and attempt < MAX_RETRIES - 1:
                    await asyncio.sleep(RETRY_DELAYS[min(attempt, len(RETRY_DELAYS) - 1)])
                    continue
                return JSONResponse({"error": {"message": last_err, "code": "upstream_error", "status": resp.status_code}}, status_code=resp.status_code)

            if stream:
                async def iter_stream():
                    try:
                        async for chunk in resp.aiter_bytes():
                            if chunk:
                                yield chunk
                    finally:
                        await resp.aclose()
                        await client.aclose()

                return StreamingResponse(iter_stream(), status_code=resp.status_code, media_type=resp.headers.get("content-type", "text/event-stream"))

            data = await resp.aread()
            ct = resp.headers.get("content-type", "application/json")
            await resp.aclose()
            await client.aclose()
            return Response(content=data, status_code=resp.status_code, media_type=ct)
        except Exception as e:
            try:
                await client.aclose()
            except Exception:
                pass
            last_err = str(e)
            last_status = 502
            if attempt < MAX_RETRIES - 1:
                await asyncio.sleep(RETRY_DELAYS[min(attempt, len(RETRY_DELAYS) - 1)])
                continue

    return JSONResponse({"error": {"message": last_err or "Upstream failed", "code": "upstream_error"}}, status_code=last_status)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=PORT)
