#!/usr/bin/env python3
"""
MySQL URL Queue & Scraped Data Manager for Competitor Scrapers.
Integrates directly with:
- `competitor_urls` (URL registry & status tracking)
- `competitor_scraped_products` (Direct product ingestion)
"""

import os
import sys
import csv
import json
import time
import hashlib
from datetime import datetime
import pymysql

# Database Configuration from environment
MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASS = os.getenv("MYSQL_PASS")
MYSQL_DB = os.getenv("MYSQL_DB")

# Default Scrape Mode: 'remaining' or 'full'
SCRAPE_MODE = os.getenv("SCRAPE_MODE", "remaining").lower()

COMPETITOR_ID_MAP = {
    "discount living rooms": 15311,
    "tv stands outlet": 22109,
    "dining rooms outlet": 19434,
    "bedroom furniture discounts": 20604,
    "cymax": 20612,
    "homesquare": 17442,
    "bisonoffice.com": 17927,
    "bisonoffice": 17927,
    "coleman furniture": 17028,
    "emma mason": 16060,
    "home gallery stores": 15177,
    "unlimited furniture": 18096,
    "france & son": 16169,
    "english elm": 20492,
    "afa stores": 19894,
    "bed bath & beyond": 19034,
    "overstock": 16167,
    "grayson living": 20013,
    "walmart": 19877,
    "ashley": 20595,
    "ashley furniture": 20595,
    "amazon": 2392089,
    "amazon us": 2392089,
}

DOMAIN_TO_COMPETITOR = {
    "discountlivingrooms.com": ("Discount Living Rooms", 15311),
    "bedroomfurniturediscounts.com": ("Bedroom Furniture Discounts", 20604),
    "diningroomsoutlet.com": ("Dining Rooms Outlet", 19434),
    "tvstandsoutlet.com": ("TV Stands Outlet", 22109),
    "cymax.com": ("Cymax", 20612),
    "homesquare.com": ("Homesquare", 17442),
    "overstock.com": ("Overstock", 16167),
    "bedbathandbeyond.com": ("Bed Bath & Beyond", 19034),
    "bisonoffice.com": ("BisonOffice.com", 17927),
    "colemanfurniture.com": ("Coleman Furniture", 17028),
    "homegallerystores.com": ("Home Gallery Stores", 15177),
    "unlimitedfurnituregroup.com": ("Unlimited Furniture", 18096),
    "unlimitedfurniture.com": ("Unlimited Furniture", 18096),
    "emmamason.com": ("Emma Mason", 16060),
    "franceandson.com": ("France & Son", 16169),
    "englishelm.com": ("English Elm", 20492),
    "afastores.com": ("AFA Stores", 19894),
    "graysonliving.com": ("Grayson Living", 20013),
    "walmart.com": ("Walmart", 19877),
    "ashleyfurniture.com": ("Ashley", 20595),
    "amazon.com": ("Amazon US", 2392089),
}

def resolve_competitor_id(competitor_name, competitor_id=None):
    if competitor_id is not None and competitor_id > 0:
        return competitor_id
    if not competitor_name:
        return None
    name_clean = str(competitor_name).strip().lower()
    for k, v in COMPETITOR_ID_MAP.items():
        if k in name_clean or name_clean in k:
            return v
    return None

def get_competitor_from_url(url: str, default_name: str = None, default_id: int = None):
    """
    Extracts canonical competitor name and competitor_id strictly based on the URL domain.
    """
    if url:
        url_lower = str(url).lower()
        for domain, (c_name, c_id) in DOMAIN_TO_COMPETITOR.items():
            if domain in url_lower:
                return c_name, c_id
        
        # Substring / keyword fallbacks
        if "homesquare" in url_lower:
            return "Homesquare", 17442
        elif "cymax" in url_lower:
            return "Cymax", 20612
        elif "discountliving" in url_lower:
            return "Discount Living Rooms", 15311
        elif "bedroomfurniture" in url_lower:
            return "Bedroom Furniture Discounts", 20604
        elif "diningrooms" in url_lower:
            return "Dining Rooms Outlet", 19434
        elif "tvstands" in url_lower:
            return "TV Stands Outlet", 22109
        elif "bedbath" in url_lower:
            return "Bed Bath & Beyond", 19034
        elif "overstock" in url_lower:
            return "Overstock", 16167
        elif "bisonoffice" in url_lower:
            return "BisonOffice.com", 17927
        elif "colemanfurniture" in url_lower:
            return "Coleman Furniture", 17028
        elif "homegallery" in url_lower:
            return "Home Gallery Stores", 15177
        elif "unlimitedfurniture" in url_lower:
            return "Unlimited Furniture", 18096
        elif "emmamason" in url_lower:
            return "Emma Mason", 16060
        elif "franceandson" in url_lower:
            return "France & Son", 16169
        elif "englishelm" in url_lower:
            return "English Elm", 20492
        elif "afastores" in url_lower:
            return "AFA Stores", 19894
        elif "graysonliving" in url_lower:
            return "Grayson Living", 20013

    if default_name:
        cid = resolve_competitor_id(default_name, default_id)
        return default_name, cid
    return "Unknown", default_id

def get_competitor_name_from_url(url: str, default: str = None) -> str:
    name, _ = get_competitor_from_url(url, default_name=default)
    return name

def filter_urls_by_competitor(urls: list, mode: str = None, default_name: str = None, default_id: int = None) -> list:
    return filter_pending_urls(default_name, urls, competitor_id=default_id, mode=mode)

def get_connection():
    if not all([MYSQL_HOST, MYSQL_USER, MYSQL_PASS, MYSQL_DB]):
        raise ValueError("Missing database configuration in environment (MYSQL_HOST, MYSQL_USER, MYSQL_PASS, MYSQL_DB)")
    for attempt in range(5):
        try:
            return pymysql.connect(
                host=MYSQL_HOST,
                port=MYSQL_PORT,
                user=MYSQL_USER,
                password=MYSQL_PASS,
                database=MYSQL_DB,
                charset="utf8mb4",
                autocommit=True,
                connect_timeout=15,
                read_timeout=60,
                write_timeout=60
            )
        except Exception as e:
            if attempt < 4:
                time.sleep(2)
            else:
                raise e

def clean_val(v, max_len=None):
    if v is None:
        return None
    s = str(v).strip()
    if s == "":
        return None
    if max_len and len(s) > max_len:
        s = s[:max_len]
    return s

def clean_price(v):
    if not v:
        return None
    s = str(v).replace("$", "").replace(",", "").strip()
    try:
        val = float(s)
        if val < 0 or val > 99999999.99:
            return None
        return val
    except Exception:
        return None

def clean_date(v):
    if not v:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    s = str(v).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%m/%d/%Y %H:%M", "%m/%d/%Y", "%Y%m%d_%H%M%S"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            pass
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def filter_pending_urls(competitor_name, urls, competitor_id=None, mode=None):
    """
    Given a list of URLs:
    1. Determines each URL's canonical competitor dynamically from the URL domain.
    2. Checks already-scraped URLs in `competitor_scraped_products` (by url_hash) and `competitor_urls`.
    3. Registers only unscraped incoming URLs into `competitor_urls` as 'pending' under their canonical competitor.
    4. Depending on `mode` ('remaining' vs 'full'):
       - 'remaining' (default): returns ONLY URLs that have NOT yet been scraped in DB.
       - 'full': returns ALL URLs (for full re-scraping).
    """
    if not urls:
        return []

    if mode is None:
        mode = os.getenv("SCRAPE_MODE", "remaining").lower()
    else:
        mode = str(mode).lower()

    conn = None
    try:
        conn = get_connection()
        with conn.cursor() as cur:
            scraped_hashes = set()
            if mode not in ("full", "all", "force_all"):
                url_hashes = [hashlib.sha256(str(u).strip().encode("utf-8")).hexdigest() for u in urls if u]
                for i in range(0, len(url_hashes), 500):
                    h_chunk = url_hashes[i:i + 500]
                    ph = ",".join(["%s"] * len(h_chunk))
                    cur.execute(f"SELECT url_hash FROM competitor_scraped_products WHERE url_hash IN ({ph})", tuple(h_chunk))
                    for row in cur.fetchall():
                        scraped_hashes.add(row[0])
                    cur.execute(f"SELECT url_hash FROM competitor_urls WHERE url_hash IN ({ph}) AND status = 'scraped'", tuple(h_chunk))
                    for row in cur.fetchall():
                        scraped_hashes.add(row[0])

            # Register unscraped URLs (or all URLs in full mode) into competitor_urls as 'pending'
            pending_urls = []
            to_insert = []
            for u in urls:
                u_str = str(u).strip()
                if not u_str:
                    continue
                h = hashlib.sha256(u_str.encode("utf-8")).hexdigest()
                if mode not in ("full", "all", "force_all") and h in scraped_hashes:
                    continue
                pending_urls.append(u_str)
                c_name, c_id = get_competitor_from_url(u_str, default_name=competitor_name, default_id=competitor_id)
                to_insert.append((c_name, c_id, u_str, "pending"))

            batch_size = 1000
            for i in range(0, len(to_insert), batch_size):
                insert_sql = """
                INSERT IGNORE INTO competitor_urls (competitor_name, competitor_id, url, status)
                VALUES (%s, %s, %s, %s)
                """
                cur.executemany(insert_sql, to_insert[i:i + batch_size])

            if mode in ("full", "all", "force_all"):
                print(f"[{competitor_name or 'All'}] Scrape Mode: FULL. Total URLs to scrape: {len(urls):,}")
                return urls

            print(f"[{competitor_name or 'All'}] Scrape Mode: REMAINING. Total: {len(urls):,} | Already Scraped: {len(urls) - len(pending_urls):,} | Pending: {len(pending_urls):,}")
            return pending_urls

    except Exception as e:
        print(f"[{competitor_name}] DB Queue Warning: {e}. Falling back to input URLs.")
        return urls
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass

def save_scraped_product(competitor_name, competitor_id, product_data):
    """
    Saves a single scraped product dictionary to `competitor_scraped_products`
    and updates `competitor_urls` status to 'scraped'.
    """
    if not product_data:
        return False
    return save_scraped_products_batch(competitor_name, competitor_id, [product_data])

def save_scraped_products_batch(competitor_name, competitor_id, products_list):
    """
    Directly saves a batch of scraped product dictionaries to `competitor_scraped_products`,
    updates any linked `cm_pr_product_links` rows to 'scraped_ready_for_cm', and removes
    the scraped URLs from `competitor_urls`.
    """
    if not products_list:
        return True

    conn = None
    try:
        conn = get_connection()
        with conn.cursor() as cur:
            prod_values = []
            saved_hashes = []

            for p in products_list:
                url = (
                    p.get("url") or p.get("Ref Product URL") or p.get("product_url") or
                    p.get("link") or p.get("item_url")
                )
                if not url or not str(url).startswith("http"):
                    continue
                url = str(url).strip()[:1000]

                c_name, cid = get_competitor_from_url(url, default_name=competitor_name, default_id=competitor_id)

                name = clean_val(p.get("name") or p.get("Ref Product Name") or p.get("product_name") or p.get("title") or "Product", 512) or "Product"
                p_id = clean_val(p.get("product_id") or p.get("Ref Product ID") or p.get("id"), 128)
                v_id = clean_val(p.get("variant_id") or p.get("Ref Variant ID") or p.get("Ref Varient ID"), 128)
                sku = clean_val(p.get("sku") or p.get("Ref SKU"), 256)
                brand = clean_val(p.get("brand") or p.get("Ref Brand Name") or p.get("brand_name"), 256)
                cat = clean_val(p.get("category") or p.get("Ref Category"), 256)
                cat_url = clean_val(p.get("category_url") or p.get("Ref Category URL"), 1000)
                mpn = clean_val(p.get("mpn") or p.get("Ref MPN"), 256)
                gtin = clean_val(p.get("gtin") or p.get("Ref GTIN") or p.get("upc"), 128)
                price = clean_price(p.get("price") or p.get("Ref Price") or p.get("sale_price"))
                image = clean_val(p.get("image") or p.get("Ref Main Image") or p.get("main_image"))
                qty = clean_val(p.get("quantity") or p.get("Ref Quantity") or p.get("qty"), 64)
                attr1 = clean_val(p.get("group_attr_1") or p.get("Ref Group Attr 1"), 256)
                attr2 = clean_val(p.get("group_attr_2") or p.get("Ref Group Attr 2"), 256)
                status = clean_val(p.get("status") or p.get("Ref Status") or "In Stock", 64) or "In Stock"
                date_scraped = clean_date(p.get("date_scraped") or p.get("Date Scrapped") or p.get("date"))

                add_raw = p.get("additional_data") or p.get("Additional Product Data")
                add_json = None
                if isinstance(add_raw, (dict, list)):
                    add_json = json.dumps(add_raw)
                elif isinstance(add_raw, str) and add_raw.strip():
                    try:
                        json.loads(add_raw.strip())
                        add_json = add_raw.strip()
                    except Exception:
                        add_json = json.dumps({"raw": add_raw.strip()})

                raw_json = json.dumps(p, default=str)

                prod_values.append((
                    c_name, cid, url, p_id, v_id,
                    cat, cat_url, brand, name, sku, mpn, gtin,
                    price, image, qty, attr1, attr2, status,
                    add_json, raw_json, date_scraped
                ))
                saved_hashes.append(hashlib.sha256(url.encode("utf-8")).hexdigest())

            if not prod_values:
                return True

            # 1. Insert/update competitor_scraped_products
            sql_p = """
            INSERT INTO competitor_scraped_products (
                competitor_name, competitor_id, product_url, product_id, variant_id,
                category, category_url, brand_name, product_name, sku, mpn, gtin,
                price, main_image, quantity, group_attr_1, group_attr_2, status,
                additional_data, raw_row, date_scraped
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON DUPLICATE KEY UPDATE
                competitor_name = VALUES(competitor_name),
                competitor_id = COALESCE(VALUES(competitor_id), competitor_scraped_products.competitor_id),
                product_id = COALESCE(VALUES(product_id), competitor_scraped_products.product_id),
                variant_id = COALESCE(VALUES(variant_id), competitor_scraped_products.variant_id),
                category = COALESCE(VALUES(category), competitor_scraped_products.category),
                category_url = COALESCE(VALUES(category_url), competitor_scraped_products.category_url),
                brand_name = COALESCE(VALUES(brand_name), competitor_scraped_products.brand_name),
                product_name = VALUES(product_name),
                sku = COALESCE(VALUES(sku), competitor_scraped_products.sku),
                mpn = COALESCE(VALUES(mpn), competitor_scraped_products.mpn),
                gtin = COALESCE(VALUES(gtin), competitor_scraped_products.gtin),
                price = COALESCE(VALUES(price), competitor_scraped_products.price),
                main_image = COALESCE(VALUES(main_image), competitor_scraped_products.main_image),
                quantity = COALESCE(VALUES(quantity), competitor_scraped_products.quantity),
                group_attr_1 = COALESCE(VALUES(group_attr_1), competitor_scraped_products.group_attr_1),
                group_attr_2 = COALESCE(VALUES(group_attr_2), competitor_scraped_products.group_attr_2),
                status = VALUES(status),
                additional_data = COALESCE(VALUES(additional_data), competitor_scraped_products.additional_data),
                raw_row = VALUES(raw_row),
                date_scraped = VALUES(date_scraped),
                updated_at = CURRENT_TIMESTAMP;
            """
            cur.executemany(sql_p, prod_values)

            # 2. Update any linked cm_pr_product_links and DELETE scraped URLs from competitor_urls
            unique_hashes = list(dict.fromkeys(saved_hashes))
            for i in range(0, len(unique_hashes), 500):
                h_chunk = unique_hashes[i:i + 500]
                ph = ",".join(["%s"] * len(h_chunk))
                cur.execute(f"SELECT id, url_hash FROM competitor_scraped_products WHERE url_hash IN ({ph})", tuple(h_chunk))
                csp_by_hash = {r[1]: r[0] for r in cur.fetchall()}
                cur.execute(f"SELECT id, url_hash FROM competitor_urls WHERE url_hash IN ({ph})", tuple(h_chunk))
                url_rows = cur.fetchall()
                for cu_id, uh in url_rows:
                    csp_id = csp_by_hash.get(uh)
                    cur.execute(
                        "UPDATE cm_pr_product_links SET cm_match_status = 'scraped_ready_for_cm', competitor_url_id = NULL, url_hash = COALESCE(url_hash, %s), scraped_product_id = COALESCE(%s, scraped_product_id), updated_at = CURRENT_TIMESTAMP WHERE competitor_url_id = %s OR url_hash = %s",
                        (uh, csp_id, cu_id, uh),
                    )
                for uh, csp_id in csp_by_hash.items():
                    cur.execute(
                        "UPDATE cm_pr_product_links SET cm_match_status = 'scraped_ready_for_cm', scraped_product_id = COALESCE(%s, scraped_product_id), updated_at = CURRENT_TIMESTAMP WHERE url_hash = %s AND cm_match_status != 'scraped_ready_for_cm'",
                        (csp_id, uh),
                    )
                cur.execute(f"DELETE FROM competitor_urls WHERE url_hash IN ({ph})", tuple(h_chunk))

            return True
    except Exception as e:
        print(f"[{competitor_name}] Error saving scraped products batch to DB: {e}")
        return False
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def ingest_csv_to_db(csv_path, competitor_name=None, competitor_id=None, batch_size=500):
    """
    Ingests a merged scraper output CSV into `competitor_scraped_products` and removes
    those scraped URLs from `competitor_urls`.
    """
    if not csv_path or not os.path.exists(csv_path):
        print(f"CSV file not found for ingestion: {csv_path}")
        return 0

    rows = []
    with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            u = (
                row.get("url") or row.get("Ref Product URL") or row.get("product_url") or
                row.get("link") or row.get("item_url") or ""
            ).strip()
            if u.startswith("http"):
                rows.append(row)

    if not rows:
        print(f"No scraped rows found in {csv_path}")
        return 0

    total_saved = 0
    for i in range(0, len(rows), batch_size):
        chunk = rows[i:i + batch_size]
        if save_scraped_products_batch(competitor_name, competitor_id, chunk):
            total_saved += len(chunk)

    print(f"[{competitor_name or 'CSV'}] Ingested {total_saved:,} scraped row(s) into competitor_scraped_products and removed scraped URLs from competitor_urls.")
    return total_saved

def mark_url_failed(url, error_message="", max_retries=3):
    """Increment retry_count on a failed competitor_urls row and mark status='failed' once max_retries is reached."""
    if not url:
        return False
    conn = None
    try:
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE competitor_urls
                SET retry_count = COALESCE(retry_count, 0) + 1,
                    status = CASE WHEN COALESCE(retry_count, 0) + 1 >= %s THEN 'failed' ELSE 'pending' END,
                    error_message = %s,
                    updated_at = CURRENT_TIMESTAMP
                WHERE url = %s AND status IN ('pending', 'scraping')
                """,
                (int(max_retries), str(error_message or "fetch_failed")[:1000], str(url).strip()[:1000]),
            )
            return True
    except Exception as e:
        print(f"Error marking failed URL {url}: {e}")
        return False
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def get_pending_urls_from_db(competitor_name, limit=0):
    """
    Directly query pending URLs for a competitor from `competitor_urls`.
    """
    return load_pending_urls_for_plan(competitor_name=competitor_name, limit=limit)


def load_pending_urls_for_plan(competitor_name=None, competitor_id=None, batch_id="", limit=0, source_type=""):
    """
    Load pending product URLs from `competitor_urls` for workflow `plan` jobs.
    Priority:
      1. If `batch_id` is set, return only rows tagged with that batch_id (status='pending').
      2. Otherwise filter by competitor_id / competitor_name (status='pending').
    Optional `source_type` filter: 'sitemap', 'sync' (non-sitemap), or exact source_type value.
    """
    conn = None
    try:
        conn = get_connection()
        with conn.cursor() as cur:
            where = ["status = 'pending'"]
            params = []

            bid = str(batch_id or "").strip()
            if bid:
                where.append("batch_id = %s")
                params.append(bid)
            elif competitor_id and competitor_name:
                where.append("(competitor_id = %s OR competitor_name = %s)")
                params.extend([int(competitor_id), str(competitor_name)])
            elif competitor_id:
                where.append("competitor_id = %s")
                params.append(int(competitor_id))
            elif competitor_name:
                where.append("competitor_name = %s")
                params.append(str(competitor_name))
            else:
                return []

            st = str(source_type or "").strip().lower()
            if st == "sync":
                where.append("source_type != 'sitemap'")
            elif st and st != "all":
                where.append("source_type = %s")
                params.append(st)

            sql = f"SELECT url FROM competitor_urls WHERE {' AND '.join(where)} ORDER BY id ASC"
            if limit and int(limit) > 0:
                sql += " LIMIT %s"
                params.append(int(limit))

            cur.execute(sql, tuple(params))
            return [row[0].strip() for row in cur.fetchall() if row[0] and row[0].strip().startswith("http")]
    except Exception as e:
        print(f"Error loading pending URLs for plan (cid={competitor_id}, name={competitor_name}, batch={batch_id}): {e}")
        return []
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="DB Queue & Scraped Data Manager")
    parser.add_argument("--competitor", type=str, help="Competitor name")
    parser.add_argument("--competitor-id", type=int, default=0, help="Competitor ID")
    parser.add_argument("--batch-id", type=str, default="", help="Batch ID tagged in competitor_urls")
    parser.add_argument("--limit", type=int, default=0, help="Maximum URLs to load (0 = unlimited)")
    parser.add_argument("--source-type", type=str, default="", help="Optional source_type filter (sync, sitemap, or exact value)")
    parser.add_argument("--get-pending", action="store_true", help="Print or export pending URLs from DB")
    parser.add_argument("--output", type=str, help="Output file to write pending URLs")
    parser.add_argument("--ingest-csv", type=str, default="", help="Ingest a scraped product CSV into competitor_scraped_products and remove URLs from competitor_urls")
    args = parser.parse_args()

    if args.ingest_csv:
        ingest_csv_to_db(args.ingest_csv, competitor_name=args.competitor, competitor_id=args.competitor_id or None)
    elif args.get_pending and (args.competitor or args.competitor_id or args.batch_id):
        urls = load_pending_urls_for_plan(
            competitor_name=args.competitor,
            competitor_id=args.competitor_id or None,
            batch_id=args.batch_id,
            limit=args.limit,
            source_type=args.source_type,
        )
        label = args.batch_id or args.competitor or f"cid={args.competitor_id}"
        print(f"[{label}] Found {len(urls):,} pending URLs in DB.")
        if args.output:
            with open(args.output, "w", encoding="utf-8") as f:
                f.write("\n".join(urls))
            print(f"Exported to {args.output}")
        else:
            for u in urls[:20]:
                print(u)
