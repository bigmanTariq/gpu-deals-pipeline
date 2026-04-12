"""
Mock eBay scraper for testing purposes
This simulates the eBay scraper functionality without making actual web requests
"""

import json
import csv
import time
import random
from typing import List, Optional
from dataclasses import dataclass, asdict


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


class MockEbayScraper:
    """Mock eBay scraper that generates realistic test data"""

    def __init__(self, delay: float = 0.1):
        """
        Initialize the mock eBay scraper

        Args:
            delay: Delay between requests in seconds (simulated)
        """
        self.delay = delay

    def search_gpus(self, query: str, max_pages: int = 3) -> List[GPUListing]:
        """
        Search for GPUs on eBay (mock implementation)

        Args:
            query: Search query (e.g., "RTX 4090", "RX 7900 XTX")
            max_pages: Maximum number of pages to scrape

        Returns:
            List of GPUListing objects
        """
        listings = []

        # Simulate different GPU prices based on query
        price_ranges = {
            "RTX 4090": (1200, 2200),
            "RTX 4080": (800, 1400),
            "RX 7900 XTX": (700, 1200),
            "RTX 3090": (600, 1000),
            "RTX 3080": (400, 800),
            "RX 6800 XT": (350, 700),
        }

        # Get price range for this query, default to RTX 4090 range
        min_price, max_price = price_ranges.get(query, (1200, 2200))

        conditions = ["New", "Open Box", "Like New", "Very Good", "Good", "Used"]
        sellers = [
            "TechStorePro",
            "GPUGuru",
            "ElectronicsDepot",
            "PCComponents",
            "HardwareHub",
        ]

        for page in range(1, max_pages + 1):
            print(f"Mock scraping page {page} for '{query}'...")

            # Simulate network delay
            time.sleep(self.delay)

            # Generate 10-20 listings per page
            num_listings = random.randint(10, 20)

            for i in range(num_listings):
                # Generate realistic price within range
                price = round(random.uniform(min_price, max_price), 2)

                # Sometimes add shipping cost
                shipping_cost = (
                    round(random.uniform(0, 25), 2) if random.random() > 0.7 else 0.0
                )

                listing = GPUListing(
                    title=f"{query} {'Founders Edition' if random.random() > 0.5 else ''} {random.choice(['24GB GDDR6X', '16GB GDDR6', '']) if random.random() > 0.3 else ''}".strip(),
                    price=price,
                    currency="USD",
                    url=f"https://www.ebay.com/itm/{random.randint(10000000000, 99999999999)}",
                    condition=random.choice(conditions),
                    shipping_cost=shipping_cost if shipping_cost > 0 else None,
                    sellers_name=random.choice(sellers)
                    if random.random() > 0.3
                    else None,
                    sellers_rating=round(random.uniform(4.0, 5.0), 1)
                    if random.random() > 0.2
                    else None,
                )
                listings.append(listing)

        return listings

    def save_to_json(self, listings: List[GPUListing], filename: str) -> None:
        """Save listings to JSON file"""
        data = [asdict(listing) for listing in listings]
        with open(filename, "w") as f:
            json.dump(data, f, indent=2)
        print(f"Saved {len(listings)} listings to {filename}")

    def save_to_csv(self, listings: List[GPUListing], filename: str) -> None:
        """Save listings to CSV file"""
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
    """Example usage of the mock eBay scraper"""
    scraper = MockEbayScraper(delay=0.1)  # Minimal delay for demo

    # Search for high-end GPUs
    gpu_queries = ["RTX 4090", "RTX 4080", "RX 7900 XTX", "RTX 3090"]

    all_listings = []

    for query in gpu_queries:
        print(f"\n{'=' * 50}")
        print(f"Searching for: {query}")
        print(f"{'=' * 50}")

        listings = scraper.search_gpus(query, max_pages=2)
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

            # Condition breakdown
            conditions = [l.condition for l in all_listings if l.condition]
            if conditions:
                from collections import Counter

                condition_counts = Counter(conditions)
                print(f"  Condition breakdown: {dict(condition_counts)}")


if __name__ == "__main__":
    main()
