# eBay GPU Scraper

A Python scraper for extracting GPU pricing data from eBay listings, designed to integrate into data pipelines for market analysis and price monitoring.

## Overview

This scraper extracts GPU listing data from eBay search results, including:
- Product titles
- Prices
- Currencies
- Listing URLs
- Conditions (New, Used, etc.)
- Shipping costs
- Seller information

## Files

- `ebay_scraper.py`: Full-featured scraper with error handling and rate limiting
- `ebay_scraper_mock.py`: Mock version for testing and development (generates realistic test data)
- `simple_test.py`: Basic connectivity test for eBay
- `test_scraper.py`: Advanced test with detailed headers

## Installation

```bash
pip install -e .
```

Dependencies are specified in `pyproject.toml`:
- requests>=2.25.1
- beautifulsoup4>=4.9.3

## Usage

### Production Scraper

```python
from ebay_scraper import EbayScraper

scraper = EbayScraper(delay=2.0, max_retries=2)
listings = scraper.search_gpus("RTX 4090", max_pages=3)

# Save results
scraper.save_to_json(listings, "rtx_4090_listings.json")
scraper.save_to_csv(listings, "rtx_4090_listings.csv")
```

### Mock Scraper (for development/testing)

```python
from ebay_scraper_mock import MockEbayScraper

scraper = MockEbayScraper(delay=0.1)
listings = scraper.search_gpus("RTX 4090", max_pages=2)
```

## Data Output

The scraper outputs data in both JSON and CSV formats:

### JSON Format
```json
[
  {
    "title": "RTX 4090 Founders Edition",
    "price": 1599.99,
    "currency": "USD",
    "url": "https://www.ebay.com/itm/123456789",
    "condition": "New",
    "shipping_cost": 0.0,
    "sellers_name": "TechStorePro",
    "sellers_rating": 4.9
  }
]
```

### CSV Format
```
title,price,currency,url,condition,shipping_cost,sellers_name,sellers_rating
RTX 4090 Founders Edition,1599.99,USD,https://www.ebay.com/itm/123456789,New,0.0,TechStorePro,4.9
```

## Integration with Data Pipeline

This scraper is designed to work with the GPU deals pipeline architecture:

1. **Extraction**: Run scraper to collect GPU listings from eBay
2. **Storage**: Save output as JSON/CSV files
3. **Ingestion**: Use dltHub or similar tools to load data into storage
4. **Transformation**: Clean and normalize data with dbt
5. **Analysis**: Query processed data in BigQuery/GCP

### Example Airflow Task

```python
def scrape_ebay_gpus(**context):
    from ebay_scraper import EbayScraper
    
    scraper = EbayScraper(delay=2.0)
    listings = scraper.search_gpus("RTX 4090", max_pages=5)
    
    # Push to XCom for downstream tasks
    context['ti'].xcom_push(key='gpu_listings', value=[asdict(l) for l in listings])
```

## Rate Limiting and Etiquette

The scraper includes several features to be respectful to eBay's servers:

- Configurable delay between requests (default: 1.0 seconds)
- Exponential backoff with jitter for retries
- Realistic browser headers
- Randomized delays to avoid pattern detection
- Configurable maximum retry attempts

## Limitations and Considerations

1. **Terms of Service**: Please review eBay's Terms of Service before scraping
2. **Rate Limits**: eBay may block IPs that make too many requests
3. **HTML Changes**: eBay's website structure may change, requiring selector updates
4. **JavaScript**: This scraper works with server-rendered content; heavily JS-dependent pages may require Selenium

## Troubleshooting

- If you get blocked, increase the delay between requests
- Check `ebay_success.html` or `ebay_debug.html` for actual responses
- Verify your internet connection can reach eBay
- Consider using proxy rotation for large-scale scraping

## License

MIT