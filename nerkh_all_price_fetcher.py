import os
import requests
from dotenv import load_dotenv
from colorama import init, Fore, Style

init()
load_dotenv()

CONFIG = {
    "api_url": os.getenv("API_URL"),
    "api_key": os.getenv("API_KEY")
}

class NerkhPriceFetcher:
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "Content-Type": "application/json",
            "Authorization": f"Bearer {CONFIG['api_key']}"
        })

    def fetch_prices(self):
        try:
            response = self.session.get(CONFIG["api_url"])
            response.raise_for_status()
            data = response.json()

            processed = self.process_prices(data)
            self.display_prices(processed)

            return processed

        except requests.exceptions.RequestException as e:
            print(f"{Fore.RED}Error fetching prices: {e}{Style.RESET_ALL}")
            raise

    def process_prices(self, data):
        result = {}
        root = data["data"]

        categories = {
            "Gold": root["gold"],
            "Currency": root["currency"],
            "Crypto": root["crypto"]
        }

        for category, items in categories.items():
            result[category] = {}

            for name, item in items.items():
                result[category][name] = {
                    "price": self.format_price(item["current"]),
                    "min_1h": self.format_price(item["min"]["1hour"]),
                    "max_1h": self.format_price(item["max"]["1hour"]),
                    "min_12h": self.format_price(item["min"]["12hour"]),
                    "max_12h": self.format_price(item["max"]["12hour"]),
                    "timestamp": item["update"],
                    "change_1h": self.calculate_change(
                        int(item["current"]),
                        int(item["min"]["1hour"]),
                        int(item["max"]["1hour"])
                    ),
                    "change_12h": self.calculate_change(
                        int(item["current"]),
                        int(item["min"]["12hour"]),
                        int(item["max"]["12hour"])
                    )
                }

        return result

    def display_prices(self, prices):
        for category, items in prices.items():
            print(f"\n{Fore.BLUE}{Style.BRIGHT}=== {category} ==={Style.RESET_ALL}")

            for name, data in items.items():
                print(f"{Fore.CYAN}{Style.BRIGHT}{name}:{Style.RESET_ALL}")
                print(f"  Current Price: {Fore.GREEN}{data['price']}{Style.RESET_ALL}")
                print(f"  1-hour Range: {Fore.YELLOW}{data['min_1h']} - {data['max_1h']} ({self.format_change(data['change_1h'])}){Style.RESET_ALL}")
                print(f"  12-hour Range: {Fore.MAGENTA}{data['min_12h']} - {data['max_12h']} ({self.format_change(data['change_12h'])}){Style.RESET_ALL}")
                print(f"  Last Update: {Fore.LIGHTBLACK_EX}{data['timestamp']}{Style.RESET_ALL}")
                print("---")

    def calculate_change(self, current, min_price, max_price):
        range_price = max_price - min_price
        if range_price == 0:
            return 0
        return ((current - min_price) / range_price) * 100

    def format_price(self, price):
        return f"{int(price):,}"

    def format_change(self, change):
        color = Fore.GREEN if change >= 50 else Fore.RED
        return f"{color}{change:.1f}%{Style.RESET_ALL}"


if __name__ == "__main__":
    fetcher = NerkhPriceFetcher()

    try:
        fetcher.fetch_prices()
        print(f"\n{Fore.GREEN}All market prices fetched successfully{Style.RESET_ALL}")
    except Exception as e:
        print(f"{Fore.RED}Error: {e}{Style.RESET_ALL}")
        exit(1)
