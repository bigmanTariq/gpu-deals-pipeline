def main():
    print("eBay GPU Scraper - Demo")
    print("=" * 30)

    # Demo 1: Using the mock scraper (safe for development)
    print("\n1. Running mock scraper (generates test data):")
    try:
        from ebay_scraper_mock import MockEbayScraper

        mock_scraper = MockEbayScraper(delay=0.1)
        listings = mock_scraper.search_gpus("RTX 4090", max_pages=1)
        print(f"   Found {len(listings)} mock listings for RTX 4090")
        if listings:
            print(f"   Sample listing: {listings[0].title} - ${listings[0].price}")
    except Exception as e:
        print(f"   Error with mock scraper: {e}")

    # Demo 2: Show how to use the real scraper (commented out to avoid actual requests)
    print("\n2. Real scraper usage (example code - not executed to avoid requests):")
    print("   from ebay_scraper import EbayScraper")
    print("   scraper = EbayScraper(delay=2.0, max_retries=2)")
    print("   listings = scraper.search_gpus('RTX 4090', max_pages=3)")
    print("   scraper.save_to_json(listings, 'gpu_listings.json')")
    print("   scraper.save_to_csv(listings, 'gpu_listings.csv')")

    print("\nTo run the actual scraper, uncomment the code in main.py")
    print("and be mindful of eBay's rate policies and terms of service.")


if __name__ == "__main__":
    main()
