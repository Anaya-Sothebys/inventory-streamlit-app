import os
import logging
import requests
import pandas as pd
from snowflake.snowpark.context import get_active_session

try:
    import _snowflake
    def _get_secret(name: str) -> str:
        return _snowflake.get_generic_secret_string(name)
except ImportError:
    def _get_secret(name: str) -> str:
        value = os.environ.get(name.upper())
        if not value:
            raise RuntimeError(f"Secret '{name}' not found.")
        return value

logging.basicConfig(level=logging.INFO)

BRIGHTSPOT_BASE_URL = "https://dam.sothebys.com/dam/api"
WEBPROD_BASE_URL    = "http://webprod.aws.sothebys.com"
WOA_TABLE           = "STREAMLIT.property_images.CORE_WOA_PROP_IMAGES"
VIKING_TABLE        = "RAW.AUCTION.VIKING_LOTS"


def get_brightspot_auth_token() -> str | None:
    try:
        return _get_secret("brightspot_api_key")
    except Exception:
        logging.warning("Brightspot API key not available — skipping Brightspot source.")
        return None


def fetch_brightspot_images(item_id: str, sale_number: str, auth_token: str) -> list[str]:
    params = {
        "f.itemId": item_id,
        "f.saleNumber": sale_number,
        "o.image.rendition": "original",
        "type": "lot",
    }
    headers = {"Authorization": f"ApiKey {auth_token}"}

    try:
        res = requests.get(
            BRIGHTSPOT_BASE_URL + "/search",
            params=params,
            headers=headers,
            timeout=10,
        )
        res.raise_for_status()
    except requests.RequestException as e:
        logging.warning(f"Brightspot API error for item {item_id}: {e}")
        return []

    data = res.json()
    if not data.get("items"):
        return []

    primary_urls: list[str] = []
    candidate_urls: list[str] = []

    for item in data["items"]:
        for relationship in item.get("relationships", []):
            try:
                rendition_urls = [r["url"] for r in relationship["image"]["renditions"]]
            except (KeyError, TypeError):
                continue
            if relationship.get("usage") == "primary":
                primary_urls.extend(rendition_urls)
            else:
                candidate_urls.extend(rendition_urls)

    return primary_urls if primary_urls else candidate_urls


def fetch_woa_images(session, item_ids: list[str]) -> dict[str, list[str]]:
    if not item_ids:
        return {}

    placeholders = ", ".join(f"'{iid.replace(chr(39), '')}'" for iid in item_ids)
    sql = f"""
        SELECT ITEM_ID_TXT, STANDARD_IMAGE_PATH
        FROM {WOA_TABLE}
        WHERE ITEM_ID_TXT IN ({placeholders})
          AND PRIMARY_FLG = 'Y'
          AND STANDARD_IMAGE_PATH IS NOT NULL
    """
    try:
        rows = session.sql(sql).collect()
    except Exception as e:
        logging.error(f"WOA query failed: {e}")
        return {}

    result: dict[str, list[str]] = {}
    for row in rows:
        url = WEBPROD_BASE_URL + "/" + row["STANDARD_IMAGE_PATH"].lstrip("/")
        result.setdefault(row["ITEM_ID_TXT"], []).append(url)
    return result


def fetch_viking_images(session, item_ids: list[str], sale_number: str) -> dict[str, list[str]]:
    if not item_ids:
        return {}

    placeholders = ", ".join(f"'{iid.replace(chr(39), '')}'" for iid in item_ids)
    sql = f"""
        SELECT DISTINCT
            ITEM_ID,
            MEDIA_V2:images[0]:renditions[0]:url::STRING AS image_url
        FROM {VIKING_TABLE}
        WHERE SAP_AUCTION_SALE_NUMBER = '{sale_number.replace(chr(39), '')}'
          AND ITEM_ID IN ({placeholders})
          AND MEDIA_V2:images[0]:renditions[0]:url IS NOT NULL
    """
    try:
        rows = session.sql(sql).collect()
    except Exception as e:
        logging.error(f"Viking lots query failed: {e}")
        return {}

    result: dict[str, list[str]] = {}
    for row in rows:
        if row["IMAGE_URL"]:
            result.setdefault(row["ITEM_ID"], []).append(row["IMAGE_URL"])
    return result


def get_image_urls(items_df: pd.DataFrame) -> pd.DataFrame:
    """
    Input columns:  SAP_MATERIAL_ID, SALE_NUMBER, LOT_NUMBER
    Output columns: SAP_MATERIAL_ID, source, url
    source: 'brightspot' | 'core_woa' | 'viking' | 'error'
    """
    session    = get_active_session()
    auth_token = get_brightspot_auth_token()  # None if not configured

    results: list[dict] = []
    woa_misses: list[str] = []
    sale_number_by_item: dict[str, str] = {}

    for _, row in items_df.iterrows():
        item_id     = str(row["SAP_MATERIAL_ID"]).strip()
        sale_number = str(row["SALE_NUMBER"]).strip()
        sale_number_by_item[item_id] = sale_number

        urls = []
        if auth_token:
            urls = fetch_brightspot_images(item_id, sale_number, auth_token)

        if urls:
            for url in urls:
                results.append({"SAP_MATERIAL_ID": item_id, "source": "brightspot", "url": url})
        else:
            woa_misses.append(item_id)

    viking_misses: list[str] = []
    if woa_misses:
        woa_results = fetch_woa_images(session, woa_misses)
        for item_id in woa_misses:
            if item_id in woa_results:
                for url in woa_results[item_id]:
                    results.append({"SAP_MATERIAL_ID": item_id, "source": "core_woa", "url": url})
            else:
                viking_misses.append(item_id)

    if viking_misses:
        by_sale: dict[str, list[str]] = {}
        for item_id in viking_misses:
            by_sale.setdefault(sale_number_by_item[item_id], []).append(item_id)

        all_viking: dict[str, list[str]] = {}
        for sale_num, ids in by_sale.items():
            all_viking.update(fetch_viking_images(session, ids, sale_num))

        for item_id in viking_misses:
            if item_id in all_viking:
                for url in all_viking[item_id]:
                    results.append({"SAP_MATERIAL_ID": item_id, "source": "viking", "url": url})
            else:
                results.append({"SAP_MATERIAL_ID": item_id, "source": "error", "url": None})

    if not results:
        return pd.DataFrame(columns=["SAP_MATERIAL_ID", "source", "url"])

    return pd.DataFrame(results)
