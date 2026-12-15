import json
import requests
from typing import Dict, List
from .models import AirQualityData, WeatherData


class WeatherService:
    """Handle weather data from OpenWeather API"""
    
    def __init__(self, api_key: str):
        if not api_key:
            raise ValueError("OpenWeather API key is required")
        self.api_key = api_key
        self.base_url = "https://api.openweathermap.org/data/2.5"
    
    def get_weather_data(self, lat: float, lon: float) -> WeatherData:
        """Fetch current weather data for coordinates"""
        url = f"{self.base_url}/weather"
        params = {
            'lat': lat,
            'lon': lon,
            'appid': self.api_key,
            'units': 'metric'
        }
        
        response = requests.get(url, params=params)
        if response.status_code != 200:
            raise RuntimeError(f"OpenWeather API error: {response.status_code} - {response.text}")
        
        data = response.json()
        
        # Get precipitation from rain or snow if available
        precipitation = 0.0
        if 'rain' in data:
            precipitation = data['rain'].get('1h', 0.0)
        elif 'snow' in data:
            precipitation = data['snow'].get('1h', 0.0)
        
        return WeatherData(
            temperature=data['main']['temp'],
            humidity=data['main']['humidity'],
            precipitation=precipitation,
            wind_speed=data['wind']['speed'],
            pressure=data['main']['pressure'],
            coordinates=(lat, lon)
        )
    
    def get_forecast_data(self, lat: float, lon: float, days: int = 5) -> List[Dict]:
        """Fetch weather forecast data"""
        url = f"{self.base_url}/forecast"
        params = {
            'lat': lat,
            'lon': lon,
            'appid': self.api_key,
            'units': 'metric'
        }
        
        response = requests.get(url, params=params)
        if response.status_code != 200:
            raise RuntimeError(f"OpenWeather API forecast error: {response.status_code}")
        
        forecast = response.json()
        return forecast.get('list', [])[:days * 8]  # 8 forecasts per day
    
    def get_air_quality(self, lat: float, lon: float) -> AirQualityData:
        """
        Fetch real-time air quality data from OpenWeather Air Pollution API
        
        Args:
            lat: Latitude
            lon: Longitude
            
        Returns:
            AirQualityData with AQI and pollutant concentrations
        """
        url = f"{self.base_url}/air_pollution"
        params = {
            'lat': lat,
            'lon': lon,
            'appid': self.api_key
        }
        
        # Increase timeout to handle slow connections (30 seconds)
        response = requests.get(url, params=params, timeout=30)
        if response.status_code != 200:
            error_msg = f"OpenWeather Air Pollution API error: {response.status_code}"
            try:
                error_detail = response.json()
                error_msg += f" - {error_detail}"
            except:
                error_msg += f" - {response.text}"
            raise RuntimeError(error_msg)
        
        data = response.json()
        
        # Debug: Print response structure if needed
        # print(f"Air Quality API Response: {json.dumps(data, indent=2)}")
        
        # Extract air quality data from response
        if 'list' not in data or len(data['list']) == 0:
            raise RuntimeError(f"No air quality data available for this location. Response: {json.dumps(data)}")
        
        aq_data = data['list'][0]  # Current air quality
        main = aq_data.get('main', {})
        components = aq_data.get('components', {})
        
        # Validate that we have the required data
        if not main or 'aqi' not in main:
            raise RuntimeError(f"Invalid air quality response structure. Main data: {main}")
        
        # Get AQI (1-5 scale)
        aqi = main.get('aqi', 1)
        
        # Map AQI to text levels
        aqi_levels = {
            1: 'Good',
            2: 'Fair',
            3: 'Moderate',
            4: 'Poor',
            5: 'Very Poor'
        }
        aqi_level = aqi_levels.get(aqi, 'Unknown')
        
        # Extract pollutant concentrations (already in μg/m³)
        pm25 = components.get('pm2_5', 0.0)
        pm10 = components.get('pm10', 0.0)
        co_ug_m3 = components.get('co', 0.0)  # CO is in μg/m³ from OpenWeather
        no2 = components.get('no2', 0.0)
        so2 = components.get('so2', 0.0)
        o3 = components.get('o3', 0.0)
        
        # Convert CO from μg/m³ to mg/m³ (divide by 1000)
        co_mg_m3 = co_ug_m3 / 1000.0
        
        return AirQualityData(
            aqi=aqi,
            aqi_level=aqi_level,
            pm25=round(pm25, 2),
            pm10=round(pm10, 2),
            co=round(co_mg_m3, 3),  # CO in mg/m³
            no2=round(no2, 2),
            so2=round(so2, 2),
            o3=round(o3, 2),
            coordinates=(lat, lon)
        )
    
    def get_health_advisory(self, aqi: int) -> str:
        """
        Get health advisory text based on AQI level
        
        Args:
            aqi: Air Quality Index (1-5)
            
        Returns:
            Health advisory text
        """
        advisories = {
            1: "Air quality is satisfactory. No health concerns.",
            2: "Air quality is acceptable. Sensitive individuals may experience minor breathing discomfort.",
            3: "Members of sensitive groups may experience health effects. General public unlikely to be affected.",
            4: "Everyone may begin to experience health effects. Sensitive groups may experience more serious effects.",
            5: "Health alert: Everyone may experience serious health effects. Avoid outdoor activities."
        }
        return advisories.get(aqi, "Air quality data unavailable.")
    
    @staticmethod
    def _calculate_pm25_sub_aqi(pm25: float) -> int:
        """
        Calculate PM2.5 sub-AQI using US EPA standards
        
        PM2.5 (µg/m³, 24-hour) → AQI
        0–12.0     → 0–50
        12.1–35.4  → 51–100
        35.5–55.4  → 101–150
        55.5–150.4 → 151–200
        150.5–250.4 → 201–300
        >250.4     → 301–500
        """
        if pm25 <= 0:
            return 0
        elif pm25 <= 12.0:
            return int((pm25 / 12.0) * 50)
        elif pm25 <= 35.4:
            return int(51 + ((pm25 - 12.1) / (35.4 - 12.1)) * (100 - 51))
        elif pm25 <= 55.4:
            return int(101 + ((pm25 - 35.5) / (55.4 - 35.5)) * (150 - 101))
        elif pm25 <= 150.4:
            return int(151 + ((pm25 - 55.5) / (150.4 - 55.5)) * (200 - 151))
        elif pm25 <= 250.4:
            return int(201 + ((pm25 - 150.5) / (250.4 - 150.5)) * (300 - 201))
        else:
            return min(500, int(301 + ((pm25 - 250.5) / 100) * 199))
    
    @staticmethod
    def _calculate_pm10_sub_aqi(pm10: float) -> int:
        """
        Calculate PM10 sub-AQI using US EPA standards
        
        PM10 (µg/m³, 24-hour) → AQI
        0–54     → 0–50
        55–154   → 51–100
        155–254  → 101–150
        255–354  → 151–200
        355–424  → 201–300
        >424     → 301–500
        """
        if pm10 <= 0:
            return 0
        elif pm10 <= 54:
            return int((pm10 / 54) * 50)
        elif pm10 <= 154:
            return int(51 + ((pm10 - 55) / (154 - 55)) * (100 - 51))
        elif pm10 <= 254:
            return int(101 + ((pm10 - 155) / (254 - 155)) * (150 - 101))
        elif pm10 <= 354:
            return int(151 + ((pm10 - 255) / (354 - 255)) * (200 - 151))
        elif pm10 <= 424:
            return int(201 + ((pm10 - 355) / (424 - 355)) * (300 - 201))
        else:
            return min(500, int(301 + ((pm10 - 425) / 100) * 199))
    
    @staticmethod
    def _calculate_o3_sub_aqi(o3: float) -> int:
        """
        Calculate O3 sub-AQI using US EPA standards (8-hour average)
        
        O3 (µg/m³, 8-hour) → AQI
        0–107    → 0–50
        108–137  → 51–100
        138–168  → 101–150
        169–208  → 151–200
        209–392  → 201–300
        >392     → 301–500
        """
        if o3 <= 0:
            return 0
        elif o3 <= 107:
            return int((o3 / 107) * 50)
        elif o3 <= 137:
            return int(51 + ((o3 - 108) / (137 - 108)) * (100 - 51))
        elif o3 <= 168:
            return int(101 + ((o3 - 138) / (168 - 138)) * (150 - 101))
        elif o3 <= 208:
            return int(151 + ((o3 - 169) / (208 - 169)) * (200 - 151))
        elif o3 <= 392:
            return int(201 + ((o3 - 209) / (392 - 209)) * (300 - 201))
        else:
            return min(500, int(301 + ((o3 - 393) / 100) * 199))
    
    @staticmethod
    def _get_aqi_category(aqi_value: int) -> str:
        """Get US EPA AQI category based on value"""
        if aqi_value <= 50:
            return 'Good'
        elif aqi_value <= 100:
            return 'Moderate'
        elif aqi_value <= 150:
            return 'Unhealthy for Sensitive Groups'
        elif aqi_value <= 200:
            return 'Unhealthy'
        elif aqi_value <= 300:
            return 'Very Unhealthy'
        else:
            return 'Hazardous'
    
    @staticmethod
    def calculate_us_aqi(pm25: float, pm10: float = None, o3: float = None) -> Dict[str, any]:
        """
        Calculate US AQI using dominant pollutant method (US EPA standard)
        
        Final AQI = MAX(sub-AQI for PM2.5, PM10, O3)
        Dominant pollutant = pollutant with highest sub-AQI
        
        Args:
            pm25: PM2.5 concentration in µg/m³
            pm10: PM10 concentration in µg/m³ (optional)
            o3: O3 concentration in µg/m³ (optional)
            
        Returns:
            Dictionary with 'value', 'category', 'dominant_pollutant', 'sub_indices'
        """
        # Calculate sub-AQIs
        aqi_pm25 = WeatherService._calculate_pm25_sub_aqi(pm25) if pm25 is not None and pm25 >= 0 else 0
        
        aqi_pm10 = 0
        if pm10 is not None and pm10 >= 0:
            aqi_pm10 = WeatherService._calculate_pm10_sub_aqi(pm10)
        
        aqi_o3 = 0
        if o3 is not None and o3 >= 0:
            aqi_o3 = WeatherService._calculate_o3_sub_aqi(o3)
        
        # Final AQI = max of all sub-indices
        final_aqi = max(aqi_pm25, aqi_pm10, aqi_o3)
        
        # Determine dominant pollutant
        dominant_pollutant = 'PM2.5'
        if aqi_pm10 > aqi_pm25 and aqi_pm10 >= aqi_o3:
            dominant_pollutant = 'PM10'
        elif aqi_o3 > aqi_pm25 and aqi_o3 > aqi_pm10:
            dominant_pollutant = 'O3'
        
        return {
            'value': final_aqi,
            'category': WeatherService._get_aqi_category(final_aqi),
            'dominant_pollutant': dominant_pollutant,
            'standard': 'US EPA',
            'sub_indices': {
                'pm25': aqi_pm25,
                'pm10': aqi_pm10,
                'o3': aqi_o3
            }
        }
