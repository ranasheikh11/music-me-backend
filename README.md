# Music Me resolver backend

```bash
cd backend
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --port 8787
```
Then in the app: **Settings → Resolver backend → `http://localhost:8787`**.
Keep `yt-dlp` updated (`pip install -U yt-dlp`) — YouTube changes often.
