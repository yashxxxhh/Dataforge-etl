"""
Mock API data generator — simulates a weather/metrics API response.
Used in the ETL pipeline to represent live API ingestion.
"""
import json
import random
from datetime import datetime, timedelta


CITIES = ["New York", "London", "Tokyo", "Sydney", "Berlin", "Toronto", "Mumbai", "São Paulo"]
CONDITIONS = ["sunny", "cloudy", "rainy", "windy", "stormy", "foggy"]


def generate_weather_records(n: int = 20, base_date: str = None) -> list[dict]:
    """Generate n mock weather API records."""
    base = datetime.fromisoformat(base_date) if base_date else datetime(2024, 1, 15)
    records = []

    for i in range(n):
        city = random.choice(CITIES)
        ts = base + timedelta(hours=i * 2)
        records.append({
            "record_id": f"WX-{1000 + i:04d}",
            "city": city,
            "country_code": _city_country(city),
            "temperature_c": round(random.uniform(-5, 38), 1),
            "humidity_pct": random.randint(20, 95),
            "wind_speed_kmh": round(random.uniform(0, 80), 1),
            "condition": random.choice(CONDITIONS),
            "recorded_at": ts.isoformat() + "Z",
            "source": "mock_weather_api_v1",
        })

    return records


def _city_country(city: str) -> str:
    mapping = {
        "New York": "US", "London": "GB", "Tokyo": "JP",
        "Sydney": "AU", "Berlin": "DE", "Toronto": "CA",
        "Mumbai": "IN", "São Paulo": "BR",
    }
    return mapping.get(city, "XX")


if __name__ == "__main__":
    data = generate_weather_records(20)
    out = "data/raw/api/weather_mock.json"
    with open(out, "w") as f:
        json.dump(data, f, indent=2)
    print(f"Generated {len(data)} records → {out}")
