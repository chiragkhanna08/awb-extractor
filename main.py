from fastapi import FastAPI, UploadFile, File, Form, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from sse_starlette.sse import EventSourceResponse
from PyPDF2 import PdfReader
import fitz  # PyMuPDF
import tempfile
import pytesseract
from PIL import Image
import re, io, csv, os, time, asyncio
from io import StringIO

app = FastAPI(title="AWB Extractor - Flipkart & Meesho")

UPLOAD_DIR = "uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

# On Windows, set tesseract executable path automatically if present
if os.name == "nt":
    default_tesseract = r"C:\Program Files\Tesseract-OCR\tesseract.exe"
    if os.path.exists(default_tesseract):
        pytesseract.pytesseract.tesseract_cmd = default_tesseract

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # tighten this in production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Disposition"],
)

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
            if progress_messages and progress_messages[-1].startswith("ðŸŽ‰ Completed"):
                yield "event: message\ndata: DONE\n\n"
                break

    return EventSourceResponse(event_generator())


# -------------------------------
# Flipkart Parser (keeps using PdfReader)
# -------------------------------
def extract_flipkart(reader: PdfReader):
    order_regex = re.compile(r"\bOD\d{8,25}\b", re.IGNORECASE)
    tracking_regex = re.compile(r"\b(?!OD)[A-Z0-9]{8,20}\b", re.IGNORECASE)
    rows = []

    total_pages = len(reader.pages)
    log_progress(f"ðŸŸ¦ Detected Flipkart manifest, total pages: {total_pages}")

    for page_num, page in enumerate(reader.pages, start=1):
        text = page.extract_text() or ""
        lines = text.splitlines()
        progress_messages.append(f"PROGRESS:{page_num}/{total_pages}")

        for i in range(len(lines) - 1):
            tracking_match = tracking_regex.search(lines[i])
            order_match = order_regex.search(lines[i + 1])
            if tracking_match and order_match:
                rows.append(
                    {"order_id": order_match.group(), "awb": tracking_match.group()}
                )

    return rows


# -------------------------------
# Meesho Parser (text + OCR fallback)
# -------------------------------
def extract_meesho(pdf_path: str, ocr_fallback: bool = True):
    """
    Parse Meesho supplier manifest blocks. Uses PyMuPDF text extraction first,
    and for pages with empty text, will render and OCR them with pytesseract
    (if available and ocr_fallback=True).
    Returns list of dicts: {'SubOrderNo','SKU','AWB','page','context'}
    """
    rows = []
    try:
        doc = fitz.open(pdf_path)
    except Exception as e:
        log_progress(f"❌ Failed to open PDF with PyMuPDF: {e}")
        return []

    log_progress(f"📄 Opened PDF ({len(doc)} pages) for Meesho parsing")

    # Patterns
    sno_suborder_re = re.compile(r"^\s*(\d{1,4})\s+(\d{6,20})\s*$")
    sku_re = re.compile(r"(\d+_\d+)")
    # AWB: numeric (8-20 digits) or 1-3 letter prefix + alnum (total 6-20)
    awb_re = re.compile(r"(?:\b[0-9]{8,20}\b|\b[A-Za-z]{1,3}[0-9A-Za-z]{5,18}\b)")

    for page_num, page in enumerate(doc, start=1):
        try:
            text = page.get_text("text") or ""
        except Exception:
            text = ""

        used_ocr = False

        # If no text and OCR allowed, render page to image and OCR
        if not text.strip() and ocr_fallback:
            try:
                pix = page.get_pixmap(dpi=200)
                mode = "RGBA" if pix.alpha else "RGB"
                img = Image.frombytes(mode, [pix.width, pix.height], pix.samples)
                text = pytesseract.image_to_string(img)
                used_ocr = True
            except Exception as e:
                log_progress(f"⚠️ OCR failed on page {page_num}: {e}")
                text = ""

        if not text.strip():
            continue

        # normalize and split into non-empty lines
        raw_lines = [ln.rstrip() for ln in text.splitlines()]
        lines = [ln.strip() for ln in raw_lines if ln.strip() != ""]

        i = 0
        while i < len(lines):
            line = lines[i]
            m = sno_suborder_re.match(line)
            if m:
                suborder_no = m.group(2).strip()
                sku = ""
                awb = ""
                ctx_start = max(0, i - 2)
                ctx_end = min(len(lines), i + 6)
                context = " | ".join(lines[ctx_start:ctx_end])

                # scan next up-to-5 lines to find SKU and AWB (order may vary)
                for j in range(i + 1, min(i + 6, len(lines))):
                    l = lines[j]
                    if not sku:
                        sm = sku_re.search(l)
                        if sm:
                            sku = sm.group(1).strip()
                    awb_match = awb_re.search(l)
                    if awb_match:
                        candidate = awb_match.group().strip()
                        if candidate != suborder_no:
                            awb = candidate
                    if sku and awb:
                        break

                rows.append({
                    "SubOrderNo": suborder_no,
                    "SKU": sku,
                    "AWB": awb,
                    "page": page_num,
                    "context": context,
                    "ocr_used": used_ocr
                })
                i += 1
                continue

            # fallback: standalone numeric that might be a suborder (6-12 digits)
            m2 = re.match(r"^\s*(\d{6,12})\s*$", line)
            if m2:
                suborder_no = m2.group(1)
                sku = ""
                awb = ""
                ctx_start = max(0, i - 2)
                ctx_end = min(len(lines), i + 6)
                context = " | ".join(lines[ctx_start:ctx_end])
                for j in range(i + 1, min(i + 6, len(lines))):
                    l = lines[j]
                    if not sku:
                        sm = sku_re.search(l)
                        if sm:
                            sku = sm.group(1).strip()
                    awb_match = awb_re.search(l)
                    if awb_match:
                        candidate = awb_match.group().strip()
                        if candidate != suborder_no:
                            awb = candidate
                    if sku and awb:
                        break
                rows.append({
                    "SubOrderNo": suborder_no,
                    "SKU": sku,
                    "AWB": awb,
                    "page": page_num,
                    "context": context,
                    "ocr_used": used_ocr
                })
                i += 1
                continue

            i += 1

    doc.close()

    # ✅ Step 1: Combine SubOrderNo + SKU if both exist
    for r in rows:
        if r.get("SubOrderNo") and r.get("SKU"):
            r["SubOrderNo"] = f"{r['SubOrderNo']}{r['SKU']}"

    # ✅ Step 2: Fix AWB for same base SubOrderNo (_1, _2, etc.)
    awb_by_base = {}
    for r in rows:
        sub = r.get("SubOrderNo", "")
        base = re.sub(r"_[0-9]+$", "", sub)
        awb = r.get("AWB", "").strip()
        # store AWB if found (later ones override earlier)
        if awb:
            awb_by_base[base] = awb

    for r in rows:
        sub = r.get("SubOrderNo", "")
        base = re.sub(r"_[0-9]+$", "", sub)
        if base in awb_by_base:
            r["AWB"] = awb_by_base[base]

    # ✅ Step 3: Also handle different suborders sharing same AWB block on same page
    from collections import defaultdict
    page_to_rows = defaultdict(list)
    for r in rows:
        page_to_rows[r["page"]].append(r)

    for page, group in page_to_rows.items():
        # find all AWBs that appear on this page
        awbs = [r["AWB"].strip() for r in group if r.get("AWB", "").strip()]
        unique_awbs = list(set(awbs))
        if not unique_awbs:
            continue

        # Case A: Only one AWB printed on this page → assign it to all
        if len(unique_awbs) == 1:
            shared_awb = unique_awbs[0]
            for r in group:
                r["AWB"] = shared_awb
        else:
            # Case B: multiple AWBs on same page → fill only blanks adjacent to known AWB
            for i, r in enumerate(group):
                if not r.get("AWB", "").strip():
                    if i > 0 and group[i - 1].get("AWB", "").strip():
                        r["AWB"] = group[i - 1]["AWB"]
                    elif i < len(group) - 1 and group[i + 1].get("AWB", "").strip():
                        r["AWB"] = group[i + 1]["AWB"]

    log_progress(f"✅ Meesho parser found {len(rows)} candidate rows (OCR used on some pages)")
    return rows









# -------------------------------
# Main Extractor Endpoint
# -------------------------------
@app.post("/extract-awb")
async def extract_awb(
    request: Request,
    file: UploadFile = File(...),
    platform: str = Form(...),
    debug: bool = Form(False)   # optional debug flag
):
    global progress_messages
    progress_messages = []

    platform = platform.strip().lower()
    log_progress(f"ðŸ“¦ Platform selected: {platform}")

    if not file.filename.lower().endswith(".pdf"):
        raise HTTPException(status_code=400, detail="Only PDF files are supported")

    safe_fname = f"upload-{int(time.time())}.pdf"
    tmp_path = os.path.join(UPLOAD_DIR, safe_fname)

    contents = await file.read()
    with open(tmp_path, "wb") as f:
        f.write(contents)

    # Use PdfReader for Flipkart (fast text extraction)
    reader = PdfReader(tmp_path)

    if platform == "flipkart":
        rows = extract_flipkart(reader)
    elif platform == "meesho":
        rows = extract_meesho(tmp_path, ocr_fallback=True)
    else:
        raise HTTPException(status_code=400, detail="Unsupported platform selected")

    # Deduplicate rows (stable)
    seen = set()
    unique_rows = []
    for r in rows:
        key = tuple((k, r.get(k, "")) for k in sorted(r.keys()))
        if key not in seen:
            seen.add(key)
            unique_rows.append(r)

    final_rows = unique_rows

    log_progress(f"ðŸŽ‰ Completed processing, final candidate rows: {len(final_rows)}")

    # Save debug CSV always so you can inspect raw results
    debug_path = os.path.join(UPLOAD_DIR, f"parsed_debug_{int(time.time())}.csv")
    try:
        with open(debug_path, "w", newline="", encoding="utf-8") as dbg:
            if final_rows:
                # collect all keys
                keys = sorted({k for r in final_rows for k in r.keys()})
                writer = csv.DictWriter(dbg, fieldnames=keys)
                writer.writeheader()
                for r in final_rows:
                    writer.writerow({k: r.get(k, "") for k in keys})
            else:
                # write empty header for inspection purposes
                writer = csv.writer(dbg)
                writer.writerow(["SubOrderNo", "SKU", "AWB", "page", "context", "ocr_used"])
    except Exception as e:
        log_progress(f"âš ï¸ Could not write debug CSV: {e}")

    # If nothing found, return the debug CSV so you can inspect why
    if not final_rows:
        log_progress(f"âŒ Extracted 0 records â€” debug CSV written to: {debug_path}")
        # Return the debug CSV to client for direct inspection (so you don't get a bare 400)
        with open(debug_path, "rb") as fh:
            output_bytes = fh.read()
        return StreamingResponse(io.BytesIO(output_bytes),
                                 media_type="text/csv",
                                 headers={
                                     "Content-Disposition": "attachment; filename=awb_debug.csv",
                                     "X-Parse-Status": "no_records"
                                 })

    # Build field order preferentially
    all_keys = set(k for r in final_rows for k in r.keys())
    preferred = ["SubOrderNo", "SKU", "AWB", "order_id", "awb", "page", "context", "ocr_used"]
    fieldnames = [k for k in preferred if k in all_keys] + sorted(k for k in all_keys if k not in preferred)

    output = StringIO()
    writer = csv.DictWriter(output, fieldnames=fieldnames)
    writer.writeheader()
    for r in final_rows:
        writer.writerow({k: r.get(k, "") for k in fieldnames})
    output.seek(0)

    # also write a debug CSV copy in uploads for inspection
    try:
        with open(os.path.join(UPLOAD_DIR, "awb_extracted_debug.csv"), "w", newline="", encoding="utf-8") as dbg2:
            dbg_writer = csv.DictWriter(dbg2, fieldnames=fieldnames)
            dbg_writer.writeheader()
            for r in final_rows:
                dbg_writer.writerow({k: r.get(k, "") for k in fieldnames})
    except Exception as e:
        log_progress(f"âš ï¸ failed writing debug output file: {e}")

    return StreamingResponse(
        output,
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=awb_extracted.csv"}
    )