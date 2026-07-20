import csv
import io
import re
from datetime import datetime
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Depends, BackgroundTasks, Query
from fastapi.responses import StreamingResponse
from fastapi.concurrency import run_in_threadpool
from playwright.sync_api import sync_playwright
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, func
from sqlalchemy.orm import declarative_base, sessionmaker, Session

# ==========================================
# 1. Database Setup
# ==========================================
DATABASE_URL = "sqlite:///./aegisflow.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class DBProduct(Base):
    __tablename__ = "products"

    id = Column(Integer, primary_key=True, index=True)
    title = Column(String, index=True)
    price = Column(Float)
    scraped_at = Column(DateTime, default=datetime.utcnow)

Base.metadata.create_all(bind=engine)

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# ==========================================
# 2. FastAPI Setup
# ==========================================
app = FastAPI(title="AegisFlow Engine", version="1.2.0")

# ==========================================
# 3. Pydantic Schemas
# ==========================================
class ProductItem(BaseModel):
    title: str = Field(description="Name of the product")
    price: float = Field(description="Price as a numerical value")

    @field_validator('price', mode='before')
    def parse_price(cls, v):
        if isinstance(v, str):
            match = re.search(r'[\d.]+', v)
            if match:
                return float(match.group())
        return v

class ScrapedCatalog(BaseModel):
    status: str = "success"
    saved_to_db: bool = True
    total_items: int
    products: List[ProductItem]

class TaskResponse(BaseModel):
    status: str
    message: str

# ==========================================
# 4. Scraper Logic & Background Workers
# ==========================================
def sync_scrape_catalog(limit: int = 5):
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        
        page.goto("https://books.toscrape.com/", timeout=60000)
        product_elements = page.locator("article.product_pod").all()
        
        extracted_products = []
        for element in product_elements[:limit]:
            raw_title = element.locator("h3 a").get_attribute("title")
            raw_price = element.locator(".price_color").text_content()
            
            extracted_products.append({
                "title": raw_title,
                "price": raw_price
            })
            
        browser.close()
        return extracted_products

def background_scrape_task(limit: int):
    """
    Helper worker that runs Playwright scraping in the background
    and manages its own DB session.
    """
    db = SessionLocal()
    try:
        raw_items = sync_scrape_catalog(limit=limit)
        for item in raw_items:
            prod = ProductItem(**item)
            db_record = DBProduct(title=prod.title, price=prod.price)
            db.add(db_record)
        db.commit()
    except Exception as e:
        print(f"Background Scrape Error: {e}")
        db.rollback()
    finally:
        db.close()

# ==========================================
# 5. API Endpoints
# ==========================================

@app.get("/", tags=["Root"])
def read_root():
    return {"message": "AegisFlow Data Pipeline active!"}

# --- Scraper Endpoints ---

@app.get("/api/v1/scrape", response_model=ScrapedCatalog, tags=["Scraper"])
async def trigger_scrape(limit: int = 5, db: Session = Depends(get_db)):
    """
    Synchronous scraping endpoint (waits until Playwright finishes).
    """
    try:
        raw_items = await run_in_threadpool(sync_scrape_catalog, limit=limit)
        
        validated_products = []
        for item in raw_items:
            prod = ProductItem(**item)
            validated_products.append(prod)
            
            db_record = DBProduct(title=prod.title, price=prod.price)
            db.add(db_record)
            
        db.commit()

        return ScrapedCatalog(
            total_items=len(validated_products),
            products=validated_products
        )
    except Exception as e:
        print(f"Pipeline Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/v1/scrape/async", response_model=TaskResponse, tags=["Scraper"])
def trigger_async_scrape(limit: int = 5, background_tasks: BackgroundTasks = BackgroundTasks()):
    """
    Asynchronous scraping endpoint (returns immediately while Playwright runs in background).
    """
    background_tasks.add_task(background_scrape_task, limit=limit)
    return TaskResponse(
        status="accepted",
        message=f"Scraping task for {limit} items started in the background."
    )

# --- Database & Search Endpoints ---

@app.get("/api/v1/db-records", tags=["Database"])
def get_db_records(db: Session = Depends(get_db)):
    """
    Fetches all records stored in the database.
    """
    records = db.query(DBProduct).all()
    return {
        "count": len(records),
        "data": [
            {
                "id": r.id,
                "title": r.title,
                "price": r.price,
                "scraped_at": r.scraped_at
            }
            for r in records
        ]
    }

@app.get("/api/v1/db-records/search", tags=["Database"])
def search_db_records(
    keyword: Optional[str] = Query(None, description="Search term in title"),
    min_price: Optional[float] = Query(None, ge=0, description="Minimum price filter"),
    max_price: Optional[float] = Query(None, ge=0, description="Maximum price filter"),
    db: Session = Depends(get_db)
):
    """
    Search and filter stored records by keyword and price range.
    """
    query = db.query(DBProduct)

    if keyword:
        query = query.filter(DBProduct.title.ilike(f"%{keyword}%"))
    if min_price is not None:
        query = query.filter(DBProduct.price >= min_price)
    if max_price is not None:
        query = query.filter(DBProduct.price <= max_price)

    results = query.all()

    return {
        "count": len(results),
        "filters_applied": {
            "keyword": keyword,
            "min_price": min_price,
            "max_price": max_price
        },
        "data": results
    }

@app.delete("/api/v1/db-records", tags=["Database"])
def clear_all_db_records(db: Session = Depends(get_db)):
    """
    Deletes all records from the database table.
    """
    deleted_count = db.query(DBProduct).delete()
    db.commit()

    return {
        "status": "success",
        "message": f"Successfully deleted {deleted_count} record(s)."
    }

# --- Export & Analytics Endpoints ---

@app.get("/api/v1/export/csv", tags=["Export"])
def export_products_csv(db: Session = Depends(get_db)):
    """
    Streams all persisted products as a downloadable CSV.
    """
    products = db.query(DBProduct).all()

    output = io.StringIO()
    writer = csv.writer(output)

    writer.writerow(["ID", "Title", "Price ($)", "Scraped At"])

    for product in products:
        writer.writerow([
            product.id,
            product.title,
            product.price,
            product.scraped_at.strftime("%Y-%m-%d %H:%M:%S") if product.scraped_at else ""
        ])

    output.seek(0)

    timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"aegisflow_export_{timestamp_str}.csv"

    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )

@app.get("/api/v1/analytics/summary", tags=["Analytics"])
def get_catalog_analytics(db: Session = Depends(get_db)):
    """
    Computes summary metrics (total count, average, min, and max price) across the catalog.
    """
    total_count = db.query(func.count(DBProduct.id)).scalar() or 0

    if total_count == 0:
        return {
            "total_items": 0,
            "average_price": 0.0,
            "min_price": 0.0,
            "max_price": 0.0
        }

    avg_price = db.query(func.avg(DBProduct.price)).scalar() or 0.0
    min_price = db.query(func.min(DBProduct.price)).scalar() or 0.0
    max_price = db.query(func.max(DBProduct.price)).scalar() or 0.0

    return {
        "total_items": total_count,
        "average_price": round(avg_price, 2),
        "min_price": round(min_price, 2),
        "max_price": round(max_price, 2)
    }