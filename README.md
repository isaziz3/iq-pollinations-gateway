# IQ Pollinations Gateway

بوابة OpenAI-compatible بسيطة لنشرها على Render كـ Web Service (Docker).

## Endpoints
- `GET /health` → `{"ok":true}`
- `GET /v1/models`
- `POST /v1/chat/completions` (يدعم stream)

## Env vars
- `UPSTREAM_BASE_URL` (default: `https://text.pollinations.ai/openai`)
- `UPSTREAM_MODEL` (default: `openai-fast`)
- `UPSTREAM_API_KEY` (اختياري)
- `GATEWAY_API_KEY` (اختياري)
