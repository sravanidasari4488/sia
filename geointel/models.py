from typing import Tuple
from dataclasses import dataclass


@dataclass
class BoundingBox:
    """Bounding box coordinates"""
    min_lon: float
    min_lat: float
    max_lon: float
    max_lat: float


@dataclass
class LandCoverResult:
    """Land cover classification results"""
    urban: float
    forest: float
    vegetation: float
    water: float
    total_pixels: int
    bare: float = 0.0


@dataclass
class WeatherData:
    """Weather data from OpenWeather API"""
    temperature: float
    humidity: float
    precipitation: float
    wind_speed: float
    pressure: float
    coordinates: Tuple[float, float]


@dataclass
class AirQualityData:
    """Air quality data from OpenWeather Air Pollution API"""
    aqi: int  # Air Quality Index (1-5)
    aqi_level: str  # Good, Fair, Moderate, Poor, Very Poor
    pm25: float  # PM2.5 in μg/m³
    pm10: float  # PM10 in μg/m³
    co: float  # CO in μg/m³
    no2: float  # NO₂ in μg/m³
    so2: float  # SO₂ in μg/m³
    o3: float  # O₃ in μg/m³
    coordinates: Tuple[float, float]
