import requests
from bs4 import BeautifulSoup
import time


def test_ebay_request():
    """Test basic eBay request"""
    url = "https://www.ebay.com/sch/i.html?_nkw=rtx+4090&_sacat=0"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
    }

    try:
        print("Making request to eBay...")
        response = requests.get(url, headers=headers, timeout=10)
        print(f"Status code: {response.status_code}")
        print(f"Response length: {len(response.text)} characters")

        # Check if we got blocked
        if (
            "Please enable cookies" in response.text
            or "captcha" in response.text.lower()
        ):
            print("WARNING: Possibly blocked by eBay - got captcha or cookie message")
            return False

        # Look for common eBay elements
        if "s-item" in response.text:
            print("SUCCESS: Found s-item elements in response")
        elif "RTX 4090" in response.text:
            print("SUCCESS: Found RTX 4090 in response")
        else:
            print("WARNING: No obvious eBay content found")

        # Save a sample for inspection
        with open("ebay_sample.html", "w", encoding="utf-8") as f:
            f.write(response.text[:2000])  # First 2000 chars
        print("Saved sample response to ebay_sample.html")

        return True

    except Exception as e:
        print(f"Error: {e}")
        return False


if __name__ == "__main__":
    test_ebay_request()
