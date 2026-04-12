import requests
from bs4 import BeautifulSoup
import json
import time
import re
import random
from typing import List, Dict, Optional
from dataclasses import dataclass, asdict
from urllib.parse import quote_plus


@dataclass
class GPUListing:
    """Data class for GPU listing information"""

    title: str
    price: float
    currency: str
    url: str
    condition: Optional[str] = None
    shipping_cost: Optional[float] = None
    sellers_name: Optional[str] = None
    sellers_rating: Optional[float] = None


class EbayScraper:
    """eBay scraper for GPU listings"""

    def __init__(self, delay: float = 1.0, max_retries: int = 3):
        """
        Initialize the eBay scraper

        Args:
            delay: Base delay between requests in seconds (to be respectful)
            max_retries: Maximum number of retry attempts for failed requests
        """
        self.delay = delay
        self.max_retries = max_retries
        self.session = requests.Session()
        self.session.headers.update(
            {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
            }
        )

    def search_gpus(self, query: str, max_pages: int = 3) -> List[GPUListing]:
        """
        Search for GPUs on eBay

        Args:
            query: Search query (e.g., "RTX 4090", "RX 7900 XTX")
            max_pages: Maximum number of pages to scrape

        Returns:
            List of GPUListing objects
        """
        listings = []

        for page in range(1, max_pages + 1):
            print(f"Scraping page {page} for '{query}'...")
            url = self._build_search_url(query, page)

            # Retry logic with exponential backoff
            for attempt in range(self.max_retries):
                try:
                    response = self.session.get(url)
                    response.raise_for_status()

                    page_listings = self._parse_search_results(response.text)
                    listings.extend(page_listings)

                    # Be respectful - delay between requests
                    if page < max_pages:
                        # Add jitter to delay to avoid appearing bot-like
                        jitter = random.uniform(0.5, 1.5)
                        time.sleep(self.delay * jitter)

                    break  # Success, exit retry loop

                except requests.RequestException as e:
                    print(
                        f"Attempt {attempt + 1}/{self.max_retries} failed for page {page}: {e}"
                    )
                    if attempt < self.max_retries - 1:
                        # Exponential backoff with jitter
                        wait_time = (2**attempt) + random.uniform(0, 1)
                        print(f"Waiting {wait_time:.2f} seconds before retry...")
                        time.sleep(wait_time)
                    else:
                        print(
                            f"Failed to fetch page {page} after {self.max_retries} attempts"
                        )

        return listings

    def _build_search_url(self, query: str, page: int) -> str:
        """Build eBay search URL"""
        encoded_query = quote_plus(query)
        return (
            f"https://www.ebay.com/sch/i.html?_nkw={encoded_query}&_pgn={page}&_sacat=0"
        )

    def _parse_search_results(self, html: str) -> List[GPUListing]:
        """Parse eBay search results HTML"""
        soup = BeautifulSoup(html, "html.parser")
        listings = []

        # Try different selectors that eBay might use
        selectors = [
            ".s-item",
            ".s-item__wrapper",
            '[data-view-id="item"]',
            ".srp-river-result",
            ".s-item__info",
        ]

        items = []
        for selector in selectors:
            items = soup.select(selector)
            if items:
                print(f"Found {len(items)} items using selector: {selector}")
                break

        if not items:
            # Fallback: look for any elements that might contain listings
            items = soup.find_all("div", class_=re.compile(r"item|listing"))
            print(f"Fallback: Found {len(items)} items using regex class match")

        for item in items:
            listing = self._parse_listing_item(item)
            if listing:
                listings.append(listing)

        return listings

    def _parse_listing_item(self, item) -> Optional[GPUListing]:
        """Parse a single listing item"""
        try:
            # Extract title
            title_elem = item.select_one(".s-item__title, .s-item__title--has-tags, h3")
            if not title_elem:
                return None
            title = title_elem.get_text(strip=True)

            # Skip if it's a promotional item or search suggestion
            if "Shop on eBay" in title or "New Listing" in title and len(title) < 20:
                return None

            # Extract URL
            link_elem = item.select_one(".s-item__link, a")
            url = link_elem.get("href") if link_elem else ""

            # Extract price
            price_elem = item.select_one(
                ".s-item__price, .notranslate, .s-item__price--standard"
            )
            if not price_elem:
                return None

            price_text = price_elem.get_text(strip=True)
            price, currency = self._extract_price(price_text)

            if price is None:
                return None

            # Extract condition (optional)
            condition_elem = item.select_one(".SECONDARY_INFO, .s-item__subtitle")
            condition = condition_elem.get_text(strip=True) if condition_elem else None

            # Extract shipping cost (optional)
            shipping_elem = item.select_one(".s-item__shipping, .s-item__logisticsCost")
            shipping_cost = None
            if shipping_elem:
                shipping_text = shipping_elem.get_text(strip=True)
                shipping_cost = self._extract_shipping_cost(shipping_text)

            # Extract seller info (optional)
            seller_elem = item.select_one(
                ".s-item__seller-info-text, .s-item__seller-info"
            )
            sellers_name = seller_elem.get_text(strip=True) if seller_elem else None

            return GPUListing(
                title=title,
                price=price,
                currency=currency,
                url=url,
                condition=condition,
                shipping_cost=shipping_cost,
                sellers_name=sellers_name,
            )

        except Exception as e:
            # If we can't parse an individual item, skip it
            print(f"Error parsing item: {e}")
            return None

    def _extract_price(self, price_text: str) -> tuple[Optional[float], str]:
        """Extract price and currency from price text"""
        # Remove extra whitespace
        price_text = price_text.strip()

        # Handle price ranges (take the lower bound)
        if " to " in price_text or " - " in price_text:
            price_text = price_text.split(" to ")[0].split(" - ")[0]

        # Extract currency symbol and number
        currency_match = re.search(r"([^\d\s,]+)\s*([\d,]+\.?\d*)", price_text)
        if currency_match:
            currency = currency_match.group(1)
            price_str = currency_match.group(2).replace(",", "")
            try:
                price = float(price_str)
                return price, currency
            except ValueError:
                pass

        # Try another pattern: number followed by currency
        price_match = re.search(r"([\d,]+\.?\d*)\s*([^\d\s,]+)", price_text)
        if price_match:
            price_str = price_match.group(1).replace(",", "")
            currency = price_match.group(2)
            try:
                price = float(price_str)
                return price, currency
            except ValueError:
                pass

        # Try to extract just numbers if no currency found
        number_match = re.search(r"[\d,]+\.?\d*", price_text)
        if number_match:
            price_str = number_match.group().replace(",", "")
            try:
                price = float(price_str)
                return price, "USD"  # Default assumption
            except ValueError:
                pass

        return None, "USD"

    def _extract_shipping_cost(self, shipping_text: str) -> Optional[float]:
        """Extract shipping cost from shipping text"""
        if "Free" in shipping_text or "free" in shipping_text:
            return 0.0

        # Look for price pattern
        price_match = re.search(r"[+-]?\s*([\d,]+\.?\d*)", shipping_text)
        if price_match:
            price_str = price_match.group(1).replace(",", "")
            try:
                return float(price_str)
            except ValueError:
                pass

        return None

    def save_to_json(self, listings: List[GPUListing], filename: str) -> None:
        """Save listings to JSON file"""
        data = [asdict(listing) for listing in listings]
        with open(filename, "w") as f:
            json.dump(data, f, indent=2)
        print(f"Saved {len(listings)} listings to {filename}")

    def save_to_csv(self, listings: List[GPUListing], filename: str) -> None:
        """Save listings to CSV file"""
        import csv

        if not listings:
            print("No listings to save")
            return

        # Flatten the dataclass for CSV
        fieldnames = [
            "title",
            "price",
            "currency",
            "url",
            "condition",
            "shipping_cost",
            "sellers_name",
            "sellers_rating",
        ]

        with open(filename, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for listing in listings:
                row = asdict(listing)
                # Remove None values for cleaner CSV
                row = {k: v for k, v in row.items() if v is not None}
                writer.writerow(row)

        print(f"Saved {len(listings)} listings to {filename}")


def main():
    """Example usage of the eBay scraper"""
    scraper = EbayScraper(delay=2.0, max_retries=2)  # 2 second delay, 2 retries

    # Search for high-end GPUs - start with just one for testing
    gpu_queries = ["RTX 4090"]

    all_listings = []

    for query in gpu_queries:
        print(f"\n{'=' * 50}")
        print(f"Searching for: {query}")
        print(f"{'=' * 50}")

        listings = scraper.search_gpus(query, max_pages=1)  # Just 1 page for testing
        all_listings.extend(listings)

        print(f"Found {len(listings)} listings for {query}")

        # Save individual query results
        if listings:
            safe_query = query.replace(" ", "_").replace("/", "-")
            scraper.save_to_json(listings, f"ebay_{safe_query}_listings.json")
            scraper.save_to_csv(listings, f"ebay_{safe_query}_listings.csv")

    # Save combined results
    if all_listings:
        print(f"\n{'=' * 50}")
        print(f"TOTAL: {len(all_listings)} GPU listings found")
        print(f"{'=' * 50}")
        scraper.save_to_json(all_listings, "ebay_all_gpu_listings.json")
        scraper.save_to_csv(all_listings, "ebay_all_gpu_listings.csv")

        # Print summary statistics
        prices = [l.price for l in all_listings if l.price > 0]
        if prices:
            print(f"Price statistics:")
            print(f"  Min: ${min(prices):.2f}")
            print(f"  Max: ${max(prices):.2f}")
            print(f"  Avg: ${sum(prices) / len(prices):.2f}")


if __name__ == "__main__":
    main()
