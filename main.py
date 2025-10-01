from fastapi import FastAPI, UploadFile, File, HTTPException, Request
from fastapi.responses import StreamingResponse, FileResponse
from fastapi.middleware.cors import CORSMiddleware
from sse_starlette.sse import EventSourceResponse
from fastapi.staticfiles import StaticFiles
import re, io, csv, os, time, asyncio
from PyPDF2 import PdfReader

UPLOAD_DIR = os.environ.get("UPLOAD_DIR", "uploads")
os.makedirs(UPLOAD_DIR, exist_ok=True)

app = FastAPI(title="AWB Extractor")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Type"],
)

order_regex = re.compile(r"\bOD\d{8,25}\b")
tracking_regex = re.compile(r"\b(?!OD)[A-Z0-9]{8,20}\b")

progress_messages: list[str] = []

def log_progress(msg: str):
    progress_messages.append(msg)
    print(msg, flush=True)

@app.get("/progress")
async def progress_stream():
    async def event_generator():
        last_index = 0
        while True:
            await asyncio.sleep(1)
            if last_index < len(progress_messages):
                for msg in progress_messages[last_index:]:
                    yield f"event: message\ndata: {msg}\n\n"
                last_index = len(progress_messages)
            if progress_messages and progress_messages[-1].startswith("🎉 Completed"):
                yield "event: message\ndata: DONE\n\n"
                break
    return EventSourceResponse(event_generator())

@app.post("/extract-awb")
async def extract_awb(request: Request, file: UploadFile = File(...)):
    global progress_messages
    progress_messages = []

    if not file.filename.lower().endswith(".pdf"):
        raise HTTPException(status_code=400, detail="Only PDF files are supported")

    safe_fname = f"upload-{int(time.time())}.pdf"
    tmp_path = os.path.join(UPLOAD_DIR, safe_fname)

    contents = await file.read()
    with open(tmp_path, "wb") as f:
        f.write(contents)

    rows = []
    try:
        reader = PdfReader(tmp_path)
        total_pages = len(reader.pages)
        log_progress(f"Total pages: {total_pages}")

        start_time = time.time()

        for page_num, page in enumerate(reader.pages, start=1):
            if await request.is_disconnected():
                log_progress("⚠️ Client disconnected, stopping process.")
                break

            progress_messages.append(f"PROGRESS:{page_num}/{total_pages}")
            text = page.extract_text() or ""
            lines = text.splitlines()

            for i in range(len(lines) - 1):
                tracking_match = tracking_regex.search(lines[i])
                order_match = order_regex.search(lines[i + 1])
                if tracking_match and order_match:
                    rows.append({
                        "order_id": order_match.group(),
                        "tracking_id": tracking_match.group()
                    })

        total_time = time.time() - start_time
        log_progress(f"🎉 Completed processing {total_pages} pages in {total_time:.2f} sec")
        log_progress(f"✅ Extracted {len(rows)} raw pairs")

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error reading PDF: {e}")

    unique = {}
    for r in rows:
        key = (r["order_id"], r["tracking_id"])
        if key not in unique:
            unique[key] = r
    final_rows = list(unique.values())
    log_progress(f"✅ Unique records: {len(final_rows)}")

    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=["order_id", "tracking_id"])
    writer.writeheader()
    writer.writerows(final_rows)
    output.seek(0)

    headers = {"Content-Disposition": 'attachment; filename="orders_awb.csv"'}
    return StreamingResponse(iter([output.getvalue()]), media_type="text/csv", headers=headers)

# === Serve React Frontend (after npm run build) ===
if os.path.exists("build"):
    app.mount("/static", StaticFiles(directory="build/static"), name="static")

    @app.get("/")
    async def serve_react():
        return FileResponse("build/index.html")
