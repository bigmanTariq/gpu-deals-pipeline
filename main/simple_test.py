import requests
import time


def test_with_different_headers():
    """Test eBay request with more realistic headers"""

    # More realistic browser headers
    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "DNT": "1",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-User": "?1",
        "Cache-Control": "max-age=0",
    }

    url = "https://www.ebay.com/sch/i.html?_nkw=rtx+4090&_sacat=0&_pgn=1"

    try:
        print("Testing eBay request with enhanced headers...")
        session = requests.Session()
        session.headers.update(headers)

        # Add a small delay to appear more human-like
        time.sleep(2)

        response = session.get(url, timeout=15)
        print(f"Status Code: {response.status_code}")
        print(f"Final URL: {response.url}")
        print(f"Content Length: {len(response.text)}")

        # Check for common indicators of success or blocking
        if response.status_code == 200:
            if "ebay.com" in response.url and "error" not in response.url.lower():
                if "RTX 4090" in response.text or "s-item" in response.text:
                    print("SUCCESS: Got valid eBay search results!")
                    # Save for inspection
                    with open("ebay_success.html", "w", encoding="utf-8") as f:
                        f.write(response.text)
                    print("Saved successful response to ebay_success.html")
                    return True
                else:
                    print("Got 200 but content doesn't look like search results")
                    # Save for debugging
                    with open("ebay_debug.html", "w", encoding="utf-8") as f:
                        f.write(response.text[:1000])
                    print("Saved first 1000 chars to ebay_debug.html")
            else:
                print("Redirected to error page or not eBay domain")
        else:
            print(f"Non-200 status code: {response.status_code}")

        # Check if we got blocked/challenged
        if (
            "captcha" in response.text.lower()
            or "please enable" in response.text.lower()
        ):
            print("BLOCKED: Received CAPTCHA or challenge page")
        elif "access denied" in response.text.lower():
            print("BLOCKED: Access denied")

        return False

    except Exception as e:
        print(f"Request failed: {e}")
        return False


if __name__ == "__main__":
    test_with_different_headers()
