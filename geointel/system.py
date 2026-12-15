import json
import numpy as np
import ee
import requests
from typing import Dict, List, Optional
from datetime import datetime, timedelta
from .models import AirQualityData, BoundingBox, LandCoverResult
from .impact import CarbonFootprintCalculator, EconomicImpactAnalyzer
from .risk import ClimateRiskCalculator, UrbanisationRiskCalculator
from .disasters import DisasterService
from .earth_engine import EarthEngineService
from .gemini import GeminiCropRecommendationService
from .geocoding import GeocodingService
from .landcover import LandCoverClassifier, SpectralIndexClassifier
from .news import NewsService
from .features import PhysicalFeatureDetector
from .storage import SupabaseService
from .weather import WeatherService


class GeospatialIntelligenceSystem:
    """Main system orchestrating all components"""
    
    def __init__(self, opencage_key: str, openweather_key: str, earthengine_project: Optional[str] = None,
                 supabase_url: Optional[str] = None, supabase_key: Optional[str] = None,
                 newsapi_key: Optional[str] = None, gemini_api_key: Optional[str] = None):
        self.geocoding = GeocodingService(opencage_key)
        self.ee_service = EarthEngineService(project=earthengine_project)
        self.classifier = LandCoverClassifier()
        self.spectral_classifier = SpectralIndexClassifier()
        self.weather = WeatherService(openweather_key)
        self.disaster = DisasterService(openweather_key)
        self.risk_calculator = ClimateRiskCalculator()
        self.urbanisation_risk_calculator = UrbanisationRiskCalculator()
        self.carbon_calculator = CarbonFootprintCalculator()
        self.economic_analyzer = EconomicImpactAnalyzer()
        self.supabase = SupabaseService(supabase_url, supabase_key)
        self.news = NewsService(newsapi_key)
        
        # Initialize Gemini service (optional - only if API key provided)
        try:
            self.crop_recommendation = GeminiCropRecommendationService(gemini_api_key)
        except (ValueError, ImportError) as e:
            print(f"Warning: Gemini API not available: {e}")
            self.crop_recommendation = None
        
        # Initialize physical feature detector
        self.feature_detector = PhysicalFeatureDetector(self.ee_service, self.geocoding)
    
    def analyze_locality(self, city_name: str, locality_name: str, 
                        locality_polygon: ee.Geometry, locality_bbox: BoundingBox,
                        start_date: str = None, end_date: str = None) -> Dict:
        """
        Analyze a specific locality using STRICT, CITY-INVARIANT pipeline.
        
        STRICT STANDARDIZATION:
        1. Create FIXED 1km × 1km AOI centered on geocoded centroid
        2. Use Dynamic World V1 with FIXED year (2024) and season (Jan-Mar)
        3. Use pixel-level aggregation with frequencyHistogram
        4. Apply FIXED class mapping (NO adaptive logic)
        5. Return RAW results (NO corrections, NO explanations)
        
        Args:
            city_name: Name of the city
            locality_name: Name of the locality
            locality_polygon: Earth Engine polygon geometry (used only to get centroid)
            locality_bbox: Bounding box for the locality
            start_date: Ignored - uses fixed dates
            end_date: Ignored - uses fixed dates
        
        Returns:
            Dictionary with RAW analysis results
        """
        try:
            # STEP 1: Create FIXED 1km × 1km AOI centered on geocoded centroid
            geom = ee.Geometry(locality_polygon)
            geom = EarthEngineService.preprocess_locality_polygon(geom)
            
            # Get centroid for bbox
            center_lat = (locality_bbox.min_lat + locality_bbox.max_lat) / 2
            center_lon = (locality_bbox.min_lon + locality_bbox.max_lon) / 2
            
            # Create bbox for fixed AOI (1km × 1km)
            radius_km = 0.5
            radius_degrees_lat = radius_km / 111.0
            radius_degrees_lon = radius_km / (111.0 * abs(np.cos(np.radians(center_lat))))
            fixed_bbox = BoundingBox(
                min_lon=center_lon - radius_degrees_lon,
                min_lat=center_lat - radius_degrees_lat,
                max_lon=center_lon + radius_degrees_lon,
                max_lat=center_lat + radius_degrees_lat
            )
            
            # STEP 2: Get Dynamic World image with FIXED parameters (2024, Jan-Mar)
            dw_labels, image_date = self.ee_service.get_dynamic_world_image(
                geom, fixed_bbox, None, None
            )
            
            # STEP 3: Count pixels using frequencyHistogram (pixel-level aggregation)
            pixel_counts_raw = self.ee_service.count_pixels_by_class_direct(
                dw_labels, geom, scale=30
            )
            
            if not pixel_counts_raw or sum(pixel_counts_raw.values()) == 0:
                raise RuntimeError(f"No Dynamic World data available for locality '{locality_name}'")
            
            # STEP 4: Aggregate classes using STRICT mapping (NO adaptive logic)
            land_cover, classification_metadata = self.classifier.aggregate_classes(
                pixel_counts_raw, None, None, None
            )
            
            # STEP 5: Calculate AOI size (fixed 1km × 1km = 1.0 km²)
            total_pixels = sum(v for k, v in pixel_counts_raw.items() if k != -1 and k != 8)
            aoi_size_km2 = 1.0  # Fixed 1km × 1km
            
            # STEP 6: Fetch weather data and air quality (non-blocking)
            try:
                weather_data = self.weather.get_weather_data(center_lat, center_lon)
                forecast_data = self.weather.get_forecast_data(center_lat, center_lon)
            except:
                weather_data = None
                forecast_data = None
            
            # Fetch air quality data
            air_quality = None
            health_advisory = None
            try:
                print(f"Fetching air quality for coordinates: lat={center_lat}, lon={center_lon}")
                air_quality = self.weather.get_air_quality(center_lat, center_lon)
                if air_quality:
                    print(f"Air quality fetched successfully: PM2.5={air_quality.pm25}")
                    health_advisory = self.weather.get_health_advisory(air_quality.aqi)
                else:
                    print("Warning: Air quality data is None")
            except requests.exceptions.Timeout:
                print(f"ERROR: Air quality API request timed out after 30 seconds")
                air_quality = None
                health_advisory = None
            except requests.exceptions.ConnectionError as e:
                print(f"ERROR: Failed to connect to air quality API: {str(e)}")
                air_quality = None
                health_advisory = None
            except Exception as e:
                # Log error details for debugging
                import traceback
                error_details = traceback.format_exc()
                print(f"ERROR: Failed to fetch air quality data: {str(e)}")
                print(f"Traceback: {error_details}")
                air_quality = None
                health_advisory = None
            
            # Fetch weather alerts
            weather_alerts = []
            try:
                print(f"Fetching weather alerts for coordinates: lat={center_lat}, lon={center_lon}")
                weather_alerts = self.weather.get_weather_alerts(center_lat, center_lon)
                if weather_alerts:
                    print(f"Weather alerts fetched successfully: {len(weather_alerts)} alert(s)")
                else:
                    print("No active weather alerts for this location")
            except Exception as e:
                print(f"Error fetching weather alerts: {str(e)}")
                weather_alerts = []
            
            # Fetch global weather news (non-blocking)
            weather_news = []
            try:
                print("Fetching global weather and climate news")
                weather_news = self.news.get_weather_news()
                if weather_news:
                    print(f"Weather news fetched successfully: {len(weather_news)} headline(s)")
                else:
                    print("No weather news available")
            except Exception as e:
                print(f"Error fetching weather news: {str(e)}")
                weather_news = []
            
            # STEP 7: Compute risks (if weather data available)
            if weather_data:
                flood_risk = self.risk_calculator.calculate_flood_risk(
                    weather_data, land_cover, forecast_data
                )
                heat_risk = self.risk_calculator.calculate_heat_risk(
                    weather_data, land_cover
                )
                drought_risk = self.risk_calculator.calculate_drought_risk(
                    weather_data, land_cover, forecast_data
                )
            else:
                flood_risk = "Unknown"
                heat_risk = "Unknown"
                drought_risk = "Unknown"
            
            # STEP 8: Return RAW output (NO confidence guessing, NO explanations, NO corrections)
            result = {
                'locality': locality_name,
                'city': city_name,
                'coordinates': {
                    'lat': float(round(center_lat, 6)),
                    'lon': float(round(center_lon, 6))
                },
                'pixel_counts': pixel_counts_raw,
                'landcover_percentages': {
                    'urban': float(round(land_cover.urban, 2)),
                    'forest': float(round(land_cover.forest, 2)),
                    'vegetation': float(round(land_cover.vegetation, 2)),
                    'water': float(round(land_cover.water, 2)),
                    'bare': float(round(land_cover.bare, 2))
                },
                'aoi_size_km2': float(round(aoi_size_km2, 2)),
                'total_pixel_count': int(total_pixels),
                'year': classification_metadata.get('year', '2024'),
                'season': classification_metadata.get('season', 'Jan-Mar'),
                'satellite_date': str(image_date) if image_date else None,
                'satellite_source': 'Google Dynamic World V1',
                'weather': {
                    'temperature': float(round(weather_data.temperature, 1)) if weather_data else None,
                    'rainfall': float(round(weather_data.precipitation, 1)) if weather_data else None,
                    'humidity': float(round(weather_data.humidity, 1)) if weather_data else None,
                    'wind_speed': float(round(weather_data.wind_speed, 1)) if weather_data else None,
                    'pressure': float(round(weather_data.pressure, 1)) if weather_data else None
                },
                'air_quality': self._build_air_quality_response(air_quality, health_advisory, land_cover.urban) if air_quality else {
                    'us_aqi': None,
                    'dominant_pollutant': 'PM2.5',
                    'transparency_note': 'AQI calculated using CPCB India standard. PM2.5 is the dominant pollutant for this location.',
                    'pollutants': {
                        'pm25': {'value': None, 'unit': 'µg/m³'},
                        'pm10': {'value': None, 'unit': 'µg/m³'},
                        'co': {'value': None, 'unit': 'mg/m³'},
                        'no2': {'value': None, 'unit': 'µg/m³'},
                        'so2': {'value': None, 'unit': 'µg/m³'},
                        'o3': {'value': None, 'unit': 'µg/m³'}
                    },
                    'health_advisory': None,
                    'urban_density_note': None,
                    'data_source': 'OpenWeather Air Pollution API',
                    'error': 'Air quality data unavailable - API request timed out or connection failed. Please check your internet connection and try again.'
                },
                'flood_risk': str(flood_risk),
                'heat_risk': str(heat_risk),
                'drought_risk': str(drought_risk),
                'weather_alerts': weather_alerts if weather_alerts else [],
                'weather_news': weather_news if weather_news else [],
                'classification_metadata': classification_metadata
            }
            
            # Debug: Print air quality data to verify it's being returned
            if air_quality:
                us_aqi = result['air_quality']['us_aqi']['value'] if result.get('air_quality', {}).get('us_aqi', {}).get('value') else None
                pm25 = result['air_quality']['pollutants']['pm25']['value'] if result.get('air_quality', {}).get('pollutants', {}).get('pm25', {}).get('value') else None
                co = result['air_quality']['pollutants']['co']['value'] if result.get('air_quality', {}).get('pollutants', {}).get('co', {}).get('value') else None
                print(f"DEBUG: Air quality data in response: US AQI={us_aqi}, PM2.5={pm25}, CO={co}")
            else:
                print("DEBUG: Air quality data is None in response")
                print(f"DEBUG: Air quality error field: {result.get('air_quality', {}).get('error', 'NOT SET')}")
                print(f"DEBUG: Full air_quality structure: {json.dumps(result.get('air_quality', {}), indent=2)}")
            
            return result
            
        except KeyError as e:
            # Provide more context for KeyError
            error_msg = f"KeyError: Missing key '{e}' in data structure. "
            import traceback
            error_msg += f"Traceback: {traceback.format_exc()}"
            raise RuntimeError(f"Failed to analyze locality: {error_msg}")
        except Exception as e:
            import traceback
            error_details = traceback.format_exc()
            print(f"Error in analyze_locality: {str(e)}")
            print(f"Traceback: {error_details}")
            raise RuntimeError(f"Failed to analyze locality: {str(e)}")
    
    def _build_air_quality_response(self, air_quality: AirQualityData, health_advisory: Optional[str], urban_percent: float) -> Dict:
        """
        Build air quality response with US AQI
        
        Args:
            air_quality: AirQualityData object
            health_advisory: Health advisory text
            urban_percent: Urban land cover percentage
            
        Returns:
            Dictionary with air quality data
        """
        try:
            # Calculate US AQI using dominant pollutant method (PM2.5, PM10, O3)
            us_aqi = None
            if air_quality and air_quality.pm25 is not None and air_quality.pm25 >= 0:
                pm10_value = air_quality.pm10 if hasattr(air_quality, 'pm10') and air_quality.pm10 is not None else None
                o3_value = air_quality.o3 if hasattr(air_quality, 'o3') and air_quality.o3 is not None else None
                us_aqi = self.weather.calculate_us_aqi(
                    air_quality.pm25,
                    pm10=pm10_value,
                    o3=o3_value
                )
            
            # Generate health advisory based on US AQI
            us_health_advisory = None
            if us_aqi and us_aqi.get('value') is not None:
                us_health_advisory = self._get_us_aqi_health_advisory(us_aqi.get('value'))
            
            # Build transparency note with dominant pollutant
            dominant = us_aqi.get('dominant_pollutant', 'PM2.5') if us_aqi else 'PM2.5'
            transparency_note = f'AQI calculated using US EPA standard and dominant pollutant method. {dominant} is the dominant pollutant for this location.'
            
            return {
                'us_aqi': us_aqi,
                'dominant_pollutant': dominant,
                'transparency_note': transparency_note,
                'pollutants': {
                    'pm25': {
                        'value': float(round(air_quality.pm25, 2)) if air_quality and hasattr(air_quality, 'pm25') and air_quality.pm25 is not None else None,
                        'unit': 'µg/m³'
                    },
                    'pm10': {
                        'value': float(round(air_quality.pm10, 2)) if air_quality and hasattr(air_quality, 'pm10') and air_quality.pm10 is not None else None,
                        'unit': 'µg/m³'
                    },
                    'co': {
                        'value': float(round(air_quality.co, 3)) if air_quality and hasattr(air_quality, 'co') and air_quality.co is not None else None,
                        'unit': 'mg/m³'
                    },
                    'no2': {
                        'value': float(round(air_quality.no2, 2)) if air_quality and hasattr(air_quality, 'no2') and air_quality.no2 is not None else None,
                        'unit': 'µg/m³'
                    },
                    'so2': {
                        'value': float(round(air_quality.so2, 2)) if air_quality and hasattr(air_quality, 'so2') and air_quality.so2 is not None else None,
                        'unit': 'µg/m³'
                    },
                    'o3': {
                        'value': float(round(air_quality.o3, 2)) if air_quality and hasattr(air_quality, 'o3') and air_quality.o3 is not None else None,
                        'unit': 'µg/m³'
                    }
                },
                'health_advisory': us_health_advisory,
                'urban_density_note': self._get_urban_aqi_note(urban_percent, us_aqi.get('value') if us_aqi and us_aqi.get('value') is not None else None),
                'data_source': 'OpenWeather Air Pollution API'
            }
        except Exception as e:
            # If there's any error building the response, return a safe fallback
            print(f"Error building air quality response: {str(e)}")
            import traceback
            traceback.print_exc()
            return {
                'us_aqi': None,
                'dominant_pollutant': 'PM2.5',
                'transparency_note': 'AQI calculated using US EPA standard and dominant pollutant method. PM2.5 is the dominant pollutant for this location.',
                'pollutants': {
                    'pm25': {'value': None, 'unit': 'µg/m³'},
                    'pm10': {'value': None, 'unit': 'µg/m³'},
                    'co': {'value': None, 'unit': 'mg/m³'},
                    'no2': {'value': None, 'unit': 'µg/m³'},
                    'so2': {'value': None, 'unit': 'µg/m³'},
                    'o3': {'value': None, 'unit': 'µg/m³'}
                },
                'health_advisory': None,
                'urban_density_note': None,
                'data_source': 'OpenWeather Air Pollution API',
                'error': f'Error processing air quality data: {str(e)}'
            }
    
    def _get_us_aqi_health_advisory(self, aqi_value: int) -> str:
        """
        Get health advisory text based on US AQI value (0-500)
        
        Args:
            aqi_value: US AQI value (0-500)
            
        Returns:
            Health advisory text
        """
        if aqi_value <= 50:
            return "Air quality is satisfactory. Air pollution poses little or no risk."
        elif aqi_value <= 100:
            return "Air quality is acceptable. However, there may be a risk for some people, particularly those who are unusually sensitive to air pollution."
        elif aqi_value <= 150:
            return "Members of sensitive groups may experience health effects. The general public is less likely to be affected."
        elif aqi_value <= 200:
            return "Some members of the general public may experience health effects; members of sensitive groups may experience more serious health effects."
        elif aqi_value <= 300:
            return "Health alert: The risk of health effects is increased for everyone. Everyone may begin to experience health effects."
        else:
            return "Health warning of emergency conditions: everyone is more likely to be affected. Avoid all outdoor activities."
    
    def _get_urban_aqi_note(self, urban_percent: float, aqi: Optional[int]) -> Optional[str]:
        """
        Generate note linking high AQI to high urban density
        
        Args:
            urban_percent: Urban land cover percentage
            aqi: India AQI value (0-500) or None
            
        Returns:
            Explanation text or None
        """
        if aqi is None:
            return None
        
        # High US AQI (>=200) with high urban density (>70%)
        if aqi >= 200 and urban_percent > 70:
            return f"High US AQI ({aqi}) correlates with high urban density ({urban_percent:.1f}%). Urban areas typically have elevated pollution from traffic, industry, and reduced vegetation."
        # Moderate US AQI (150-199) with high urban density
        elif aqi >= 150 and urban_percent > 60:
            return f"Moderate to unhealthy US AQI ({aqi}) with high urban density ({urban_percent:.1f}%). Urban areas may contribute to air quality concerns."
        
        return None
    
    def get_weather_alerts(self, lat: float, lon: float) -> List[Dict]:
        """
        Fetch real-time weather alerts from OpenWeather OneCall API
        
        Args:
            lat: Latitude
            lon: Longitude
            
        Returns:
            List of weather alert dictionaries with title, severity, description, duration
        """
        try:
            # Use OneCall API 3.0 (includes alerts)
            # Note: This requires a subscription plan, but we'll handle gracefully if unavailable
            url = "https://api.openweathermap.org/data/3.0/onecall"
            params = {
                'lat': lat,
                'lon': lon,
                'appid': self.api_key,
                'exclude': 'minutely,hourly,daily,current'
            }
            
            response = requests.get(url, params=params, timeout=15)
            
            # If 3.0 fails (not subscribed), try 2.5 (may not have alerts)
            if response.status_code != 200:
                url = "https://api.openweathermap.org/data/2.5/onecall"
                response = requests.get(url, params=params, timeout=15)
            
            if response.status_code != 200:
                # No alerts available or API error
                return []
            
            data = response.json()
            alerts = []
            
            # Extract alerts from response
            if 'alerts' in data and data['alerts']:
                from datetime import datetime
                
                for alert in data['alerts']:
                    # Parse alert data
                    alert_title = alert.get('event', 'Weather Alert')
                    alert_severity = alert.get('severity', 'unknown')
                    alert_description = alert.get('description', '')
                    
                    # Parse start and end times
                    start_time = alert.get('start', 0)
                    end_time = alert.get('end', 0)
                    
                    # Convert timestamps to readable format
                    start_dt = datetime.fromtimestamp(start_time) if start_time else None
                    end_dt = datetime.fromtimestamp(end_time) if end_time else None
                    
                    duration = None
                    if start_dt and end_dt:
                        duration_hours = (end_dt - start_dt).total_seconds() / 3600
                        if duration_hours < 24:
                            duration = f"{int(duration_hours)} hours"
                        else:
                            duration_days = duration_hours / 24
                            duration = f"{duration_days:.1f} days"
                    
                    # Map alert event types to icons/categories
                    event_type = alert_title.lower()
                    alert_category = 'Weather'
                    if 'heat' in event_type or 'hot' in event_type:
                        alert_category = 'Heatwave'
                    elif 'rain' in event_type or 'precipitation' in event_type:
                        alert_category = 'Heavy Rain'
                    elif 'flood' in event_type:
                        alert_category = 'Flood'
                    elif 'thunder' in event_type or 'storm' in event_type:
                        alert_category = 'Thunderstorm'
                    elif 'cold' in event_type or 'freeze' in event_type:
                        alert_category = 'Cold Wave'
                    elif 'cyclone' in event_type or 'hurricane' in event_type or 'typhoon' in event_type:
                        alert_category = 'Cyclone'
                    
                    alerts.append({
                        'title': alert_title,
                        'category': alert_category,
                        'severity': alert_severity,
                        'description': alert_description,
                        'duration': duration,
                        'start_time': start_dt.strftime('%Y-%m-%d %H:%M') if start_dt else None,
                        'end_time': end_dt.strftime('%Y-%m-%d %H:%M') if end_dt else None,
                        'source': 'OpenWeather'
                    })
            
            return alerts
            
        except Exception as e:
            # Return empty list on error (non-blocking)
            print(f"Error fetching weather alerts: {str(e)}")
            return []
    
    def analyze_sentinel2(self, location: str, buffer_radius_km: float = 2.0,
                          start_date: str = None, end_date: str = None,
                          cloud_cover_threshold: float = 10.0) -> Dict:
        """
        Analyze land cover using Sentinel-2 SR with spectral indices
        
        STEP-BY-STEP IMPLEMENTATION:
        1. Input handling (city name or coordinates → AOI polygon)
        2. Sentinel-2 preprocessing (filter, composite, select bands)
        3. Calculate spectral indices (NDVI, NDBI, MNDWI)
        4. Rule-based land cover classification
        5. Area calculation using pixelArea()
        6. Sanity validation with warnings
        7. Return clean JSON output
        
        Args:
            location: City name (e.g., "Delhi, India") or coordinates (e.g., "28.6139,77.2090")
            buffer_radius_km: Buffer radius in kilometers (default 2 km)
            start_date: Optional start date (YYYY-MM-DD). Defaults to 12 months ago.
            end_date: Optional end date (YYYY-MM-DD). Defaults to now.
            cloud_cover_threshold: Maximum cloud cover percentage (default 10%)
        
        Returns:
            Dictionary with land cover percentages, warnings, and methodology summary
        """
        try:
            # STEP 1 — INPUT HANDLING
            aoi_polygon, bbox, center, location_name = self.geocoding.get_aoi_polygon(
                location, buffer_radius_km
            )
            center_lat, center_lon = center
            
            # STEP 2 — SENTINEL-2 PREPROCESSING
            s2_composite, image_date = self.ee_service.get_sentinel2_sr_composite(
                aoi_polygon, bbox, start_date, end_date, cloud_cover_threshold
            )
            
            # Validate that we have a valid composite
            if s2_composite is None:
                raise RuntimeError(
                    f"No Sentinel-2 data available for location '{location_name}'. "
                    f"This may indicate the area has no Sentinel-2 coverage or all images are cloud-covered."
                )
            
            # STEP 3 — SPECTRAL INDICES (MANDATORY)
            s2_with_indices = self.ee_service.calculate_spectral_indices(s2_composite)
            
            # STEP 4 — LAND COVER LOGIC (CRITICAL)
            classified_image = self.ee_service.classify_land_cover_spectral(s2_with_indices)
            
            # Validate classified image has landcover band
            band_names = classified_image.bandNames().getInfo()
            if 'landcover' not in band_names:
                raise RuntimeError("Failed to create landcover classification. Classified image missing 'landcover' band.")
            
            # STEP 5 — OPTIONAL DYNAMIC WORLD REFINEMENT
            # (Skipped for now - can be added later if needed)
            
            # STEP 6 — AREA CALCULATION
            # Calculate total AOI area
            total_aoi_area = aoi_polygon.area().getInfo()  # Area in square meters
            
            if total_aoi_area <= 0:
                raise ValueError(f"Invalid AOI area: {total_aoi_area}. Polygon may be invalid.")
            
            # Calculate area per class using pixelArea() at 10m resolution
            area_by_class = self.ee_service.calculate_area_by_class_pixelarea(
                classified_image, aoi_polygon, scale=10
            )
            
            # If area calculation failed or returned empty, use pixel count fallback
            if not area_by_class or len(area_by_class) == 0:
                print(f"Warning: Area calculation returned empty for {location_name}. Using pixel count fallback.")
                # Fallback: Use pixel counts instead of area
                pixel_counts = self.ee_service.count_pixels_by_class_direct(
                    classified_image.select('landcover'), aoi_polygon, scale=10
                )
                
                if not pixel_counts or sum(pixel_counts.values()) == 0:
                    raise RuntimeError(
                        f"No valid pixels found in Sentinel-2 image for location '{location_name}'. "
                        f"This may indicate the area has no Sentinel-2 coverage or all pixels are masked."
                    )
                
                # Convert pixel counts to percentages
                total_pixels = sum(pixel_counts.values())
                area_by_class = {
                    0: (pixel_counts.get(0, 0) / total_pixels) * total_aoi_area,  # Water
                    1: (pixel_counts.get(1, 0) / total_pixels) * total_aoi_area,  # Forest
                    2: (pixel_counts.get(2, 0) / total_pixels) * total_aoi_area,  # Urban
                    3: (pixel_counts.get(3, 0) / total_pixels) * total_aoi_area   # Vegetation
                }
            
            # Convert areas to percentages
            land_cover = self.spectral_classifier.aggregate_areas_to_percentages(
                area_by_class, total_aoi_area
            )
            
            # STEP 7 — SANITY VALIDATION (MANDATORY)
            warnings = self.spectral_classifier.validate_urban_city_results(
                land_cover, location_name
            )
            
            # STEP 8 — OUTPUT FORMAT
            result = {
                'city': location_name,
                'coordinates': {
                    'lat': center_lat,
                    'lon': center_lon
                },
                'satellite': 'Sentinel-2 (urban class also includes bare soil)',
                'resolution': '10m',
                'land_cover_percentages': {
                    'urban': round(land_cover.urban, 2),
                    'vegetation': round(land_cover.vegetation, 2),
                    'forest': round(land_cover.forest, 2),
                    'water': round(land_cover.water, 2),
                    'bare': round(land_cover.bare, 2)
                },
                'warnings': warnings,
                'methodology_summary': {
                    'data_source': 'COPERNICUS/S2_SR (Sentinel-2 Surface Reflectance)',
                    'resolution': '10 meters',
                    'date_range': {
                        'start': start_date or (datetime.now() - timedelta(days=365)).strftime('%Y-%m-%d'),
                        'end': end_date or datetime.now().strftime('%Y-%m-%d')
                    },
                    'satellite_date': image_date,
                    'cloud_cover_threshold': f'{cloud_cover_threshold}%',
                    'composite_method': 'Median composite',
                    'classification_method': 'Urban-first spectral classification',
                    'indices_used': ['NDVI', 'NDBI', 'MNDWI'],
                    'classification_rules': {
                        'water': 'MNDWI > 0.2',
                        'forest': 'NDVI > 0.6',
                        'vegetation': 'NDVI > 0.25',
                        'urban': 'Catch-all: NOT (water OR vegetation OR forest)'
                    },
                    'key_principle': 'UNKNOWN MUST DEFAULT TO URBAN. Inside an urban AOI in India, all non-vegetation, non-water surfaces default to urban.',
                    'threshold_explanations': {
                        'water_mndwi_0.2': 'Globally reliable water detection',
                        'vegetation_ndvi_0.25': 'All vegetation including parks, crops, sparse vegetation. Intentionally broad to ensure urban does not absorb vegetation.',
                        'forest_ndvi_0.6': 'Dense forest only. Stricter than typical (0.5) because in Indian cities, NDVI > 0.5 often includes parks and crop patches.',
                        'urban_catch_all': 'All pixels that do not match reliable classes (water, vegetation, forest) default to urban. This ensures concrete, asphalt, rooftops, dust-covered yards, metal roofs, and any impervious surface with spectral ambiguity defaults to urban.'
                    },
                    'priority_order': 'Water > Forest > Vegetation > Urban (catch-all)',
                    'optimized_for': 'Both coastal cities (Mumbai) and dry inland cities (Delhi, Vijayawada, Hyderabad)',
                    'expected_results': {
                        'urban_areas': '70-90% urban, 5-20% vegetation, <1% water, <1% forest'
                    },
                    'aoi_area_km2': round(total_aoi_area / 1e6, 2),
                    'buffer_radius_km': buffer_radius_km
                }
            }
            
            return result
            
        except Exception as e:
            raise RuntimeError(f"Failed to analyze location with Sentinel-2: {str(e)}")
    
    def detect_physical_features(self, location: str, buffer_radius_km: float = 2.0,
                                start_date: str = None, end_date: str = None) -> Dict:
        """
        Detect and mark physical features in satellite images
        
        Features detected:
        - Water bodies
        - Vegetation patches
        - Urban areas
        - Agricultural fields
        
        Args:
            location: Location name or coordinates
            buffer_radius_km: Buffer radius in kilometers
            start_date: Optional start date
            end_date: Optional end date
            
        Returns:
            Dictionary with detected features
        """
        return self.feature_detector.detect_features(
            location, buffer_radius_km, start_date, end_date
        )
    
    def get_crop_recommendations(self, location: str, buffer_radius_km: float = 2.0,
                                 start_date: str = None, end_date: str = None,
                                 population_per_km2: Optional[float] = None) -> Dict:
        """
        Get crop suitability recommendations for a region using Gemini API
        
        Args:
            location: Location name or coordinates
            buffer_radius_km: Buffer radius in kilometers
            start_date: Optional start date
            end_date: Optional end date
            population_per_km2: Optional population density per km²
            
        Returns:
            Dictionary with crop recommendations
        """
        if not self.crop_recommendation:
            raise RuntimeError("Gemini API key not configured. Set GEMINI_API_KEY environment variable.")
        
        # Get land cover analysis first
        land_cover_result = self.analyze_sentinel2(
            location, buffer_radius_km, start_date, end_date
        )
        
        # Extract land cover data
        land_cover = LandCoverResult(
            urban=land_cover_result['land_cover_percentages']['urban'],
            forest=land_cover_result['land_cover_percentages']['forest'],
            vegetation=land_cover_result['land_cover_percentages']['vegetation'],
            water=land_cover_result['land_cover_percentages']['water'],
            total_pixels=0
        )
        
        # Get weather data
        coords = land_cover_result['coordinates']
        try:
            weather_data = self.weather.get_weather_data(coords['lat'], coords['lon'])
        except:
            weather_data = None
        
        # Get crop recommendations
        return self.crop_recommendation.get_crop_recommendations(
            location, coords['lat'], coords['lon'], land_cover, weather_data
        )
    
    def calculate_urbanisation_risk(self, location: str, buffer_radius_km: float = 2.0,
                                    start_date: str = None, end_date: str = None,
                                    population_per_km2: Optional[float] = None) -> Dict:
        """
        Calculate Urbanisation Risk Score (URS) for a region
        
        Args:
            location: Location name or coordinates
            buffer_radius_km: Buffer radius in kilometers
            start_date: Optional start date
            end_date: Optional end date
            population_per_km2: Optional population density per km²
            
        Returns:
            Dictionary with URS score, risk level, and breakdown
        """
        # Get land cover analysis first
        land_cover_result = self.analyze_sentinel2(
            location, buffer_radius_km, start_date, end_date
        )
        
        # Extract land cover data
        land_cover = LandCoverResult(
            urban=land_cover_result['land_cover_percentages']['urban'],
            forest=land_cover_result['land_cover_percentages']['forest'],
            vegetation=land_cover_result['land_cover_percentages']['vegetation'],
            water=land_cover_result['land_cover_percentages']['water'],
            total_pixels=0
        )
        
        # Get air quality data if available
        coords = land_cover_result['coordinates']
        air_quality = None
        try:
            air_quality = self.weather.get_air_quality(coords['lat'], coords['lon'])
        except:
            pass
        
        # Calculate urbanisation risk
        urs_result = self.urbanisation_risk_calculator.calculate_urbanisation_risk(
            land_cover, population_per_km2, air_quality
        )
        
        # Combine with location info
        return {
            'location': land_cover_result['city'],
            'coordinates': coords,
            'satellite_date': land_cover_result.get('methodology_summary', {}).get('satellite_date'),
            'urbanisation_risk': urs_result,
            'land_cover_summary': land_cover_result['land_cover_percentages']
        }
    
    def analyze_time_series(self, location: str, buffer_radius_km: float = 2.0,
                           start_date: str = None, end_date: str = None,
                           interval_years: int = 1) -> Dict:
        """
        Analyze land cover changes over time
        
        Args:
            location: Location name or coordinates
            buffer_radius_km: Buffer radius in kilometers
            start_date: Start date (YYYY-MM-DD), defaults to 5 years ago
            end_date: End date (YYYY-MM-DD), defaults to now
            interval_years: Analysis interval in years (default 1 year)
            
        Returns:
            Dictionary with time-series data
        """
        from datetime import datetime, timedelta
        
        if not end_date:
            end_date = datetime.now().strftime('%Y-%m-%d')
        if not start_date:
            start_date = (datetime.now() - timedelta(days=5*365)).strftime('%Y-%m-%d')
        
        start_dt = datetime.strptime(start_date, '%Y-%m-%d')
        end_dt = datetime.strptime(end_date, '%Y-%m-%d')
        
        time_series_data = []
        current_date = start_dt
        
        while current_date <= end_dt:
            year_start = current_date.strftime('%Y-%m-%d')
            year_end = (current_date + timedelta(days=365)).strftime('%Y-%m-%d')
            
            try:
                result = self.analyze_sentinel2(
                    location, buffer_radius_km, year_start, year_end
                )
                
                time_series_data.append({
                    'year': current_date.year,
                    'date': year_start,
                    'land_cover': result['land_cover_percentages'],
                    'satellite_date': result.get('methodology_summary', {}).get('satellite_date')
                })
            except Exception as e:
                print(f"Warning: Failed to analyze {year_start}: {str(e)}")
            
            current_date += timedelta(days=365 * interval_years)
        
        # Calculate changes
        changes = {}
        if len(time_series_data) >= 2:
            first = time_series_data[0]['land_cover']
            last = time_series_data[-1]['land_cover']
            
            changes = {
                'urban_change': round(last['urban'] - first['urban'], 2),
                'forest_change': round(last['forest'] - first['forest'], 2),
                'vegetation_change': round(last['vegetation'] - first['vegetation'], 2),
                'water_change': round(last['water'] - first['water'], 2),
                'period_years': len(time_series_data) - 1
            }
        
        return {
            'location': location,
            'time_series': time_series_data,
            'changes': changes,
            'start_date': start_date,
            'end_date': end_date,
            'interval_years': interval_years
        }
    
    def get_ai_insights(self, location: str, buffer_radius_km: float = 2.0,
                       start_date: str = None, end_date: str = None,
                       population_per_km2: Optional[float] = None,
                       use_satellite_data: bool = False) -> Dict:
        """
        Get AI-powered insights using Gemini Flash
        
        Args:
            location: Location name or coordinates
            buffer_radius_km: Buffer radius in kilometers (not used if use_satellite_data=False)
            start_date: Optional start date (not used if use_satellite_data=False)
            end_date: Optional end date (not used if use_satellite_data=False)
            population_per_km2: Optional population density
            use_satellite_data: If False, uses Gemini directly without Sentinel-2 analysis
            
        Returns:
            Dictionary with AI-generated insights
        """
        if not self.crop_recommendation:
            raise RuntimeError("Gemini API key not configured")
        
        # If not using satellite data, generate insights directly from location
        if not use_satellite_data:
            return self.crop_recommendation.generate_ai_insights_from_location(location, self.geocoding)
        
        # Otherwise, use Sentinel-2 analysis (original behavior)
        try:
            # Get comprehensive analysis
            land_cover_result = self.analyze_sentinel2(
                location, buffer_radius_km, start_date, end_date
            )
            
            land_cover = LandCoverResult(
                urban=land_cover_result['land_cover_percentages']['urban'],
                forest=land_cover_result['land_cover_percentages']['forest'],
                vegetation=land_cover_result['land_cover_percentages']['vegetation'],
                water=land_cover_result['land_cover_percentages']['water'],
                total_pixels=0
            )
            
            coords = land_cover_result['coordinates']
            
            # Get weather data
            weather_data = None
            try:
                weather_data = self.weather.get_weather_data(coords['lat'], coords['lon'])
            except:
                pass
            
            # Get climate risks
            climate_risks = {}
            if weather_data:
                climate_risks = {
                    'flood': self.risk_calculator.calculate_flood_risk(weather_data, land_cover),
                    'heat': self.risk_calculator.calculate_heat_risk(weather_data, land_cover),
                    'drought': self.risk_calculator.calculate_drought_risk(weather_data, land_cover)
                }
            
            # Get air quality
            air_quality = None
            try:
                air_quality = self.weather.get_air_quality(coords['lat'], coords['lon'])
            except:
                pass
            
            # Get urbanisation risk
            urbanisation_risk = None
            try:
                urs_result = self.urbanisation_risk_calculator.calculate_urbanisation_risk(
                    land_cover, population_per_km2, air_quality
                )
                urbanisation_risk = urs_result
            except:
                pass
            
            # Generate AI insights
            insights = self.crop_recommendation.generate_ai_insights(
                location, coords['lat'], coords['lon'],
                land_cover, weather_data, climate_risks, air_quality, urbanisation_risk
            )
            
            return insights
        except Exception as e:
            # If Sentinel-2 fails, fallback to location-based insights
            print(f"Warning: Sentinel-2 analysis failed ({str(e)}), using location-based insights")
            return self.crop_recommendation.generate_ai_insights_from_location(location, self.geocoding)
    
    def calculate_carbon_footprint(self, location: str, buffer_radius_km: float = 2.0,
                                  start_date: str = None, end_date: str = None) -> Dict:
        """
        Calculate carbon footprint and sequestration potential
        
        Args:
            location: Location name or coordinates
            buffer_radius_km: Buffer radius in kilometers
            start_date: Optional start date
            end_date: Optional end date
            
        Returns:
            Dictionary with carbon calculations
        """
        land_cover_result = self.analyze_sentinel2(
            location, buffer_radius_km, start_date, end_date
        )
        
        land_cover = LandCoverResult(
            urban=land_cover_result['land_cover_percentages']['urban'],
            forest=land_cover_result['land_cover_percentages']['forest'],
            vegetation=land_cover_result['land_cover_percentages']['vegetation'],
            water=land_cover_result['land_cover_percentages']['water'],
            total_pixels=0
        )
        
        area_km2 = land_cover_result.get('methodology_summary', {}).get('aoi_area_km2', buffer_radius_km * buffer_radius_km * 3.14159)
        
        carbon_result = self.carbon_calculator.calculate_carbon_impact(land_cover, area_km2)
        
        return {
            'location': land_cover_result['city'],
            'coordinates': land_cover_result['coordinates'],
            'carbon_analysis': carbon_result,
            'land_cover_summary': land_cover_result['land_cover_percentages']
        }
    
    def calculate_economic_impact(self, location: str, buffer_radius_km: float = 2.0,
                                 start_date: str = None, end_date: str = None,
                                 population: Optional[int] = None) -> Dict:
        """
        Calculate economic impact in Indian Rupees
        
        Args:
            location: Location name or coordinates
            buffer_radius_km: Buffer radius in kilometers
            start_date: Optional start date
            end_date: Optional end date
            population: Optional population count
            
        Returns:
            Dictionary with economic impact calculations
        """
        land_cover_result = self.analyze_sentinel2(
            location, buffer_radius_km, start_date, end_date
        )
        
        land_cover = LandCoverResult(
            urban=land_cover_result['land_cover_percentages']['urban'],
            forest=land_cover_result['land_cover_percentages']['forest'],
            vegetation=land_cover_result['land_cover_percentages']['vegetation'],
            water=land_cover_result['land_cover_percentages']['water'],
            total_pixels=0
        )
        
        area_km2 = land_cover_result.get('methodology_summary', {}).get('aoi_area_km2', buffer_radius_km * buffer_radius_km * 3.14159)
        
        economic_result = self.economic_analyzer.calculate_economic_impact(
            land_cover, area_km2, population
        )
        
        return {
            'location': land_cover_result['city'],
            'coordinates': land_cover_result['coordinates'],
            'economic_analysis': economic_result,
            'land_cover_summary': land_cover_result['land_cover_percentages']
        }
    
    def analyze_location(self, location: str, start_date: str = None, 
                        end_date: str = None) -> Dict:
        """
        Main analysis function using Google Dynamic World
        
        Returns JSON with:
        - city: Location name
        - coordinates: Center coordinates
        - pixel_counts: Raw pixel counts per Dynamic World class
        - percentages: Aggregated land cover percentages
        - date_of_satellite_image: Date of the Dynamic World image
        - urbanisation_risk: Urban Risk Score and details
        """
        try:
            # Step 1: Fetch city administrative boundary polygon from OpenStreetMap
            city_polygon, bbox, center = self.geocoding.get_city_boundary_polygon(location)
            center_lat, center_lon = center
            
            # Step 2: Get Dynamic World image for city polygon
            dw_image, image_date = self.ee_service.get_dynamic_world_image(city_polygon, bbox, start_date, end_date)
            
            # Step 3: Count pixels per class using tiled reduceRegion with frequencyHistogram (only inside city polygon)
            # Uses 2km × 2km tiles with scale=30 for 9x faster processing
            pixel_counts_raw = self.ee_service.count_pixels_by_class(dw_image, city_polygon, bbox, scale=30)
            
            # Step 4: Aggregate Dynamic World classes and calculate percentages
            # Use STRICT mapping (NO adaptive logic)
            land_cover, _ = self.classifier.aggregate_classes(pixel_counts_raw, None, None, None)
            
            # Step 5: Get weather data
            weather_data = self.weather.get_weather_data(center_lat, center_lon)
            forecast_data = self.weather.get_forecast_data(center_lat, center_lon)
            
            # Step 6: Get air quality for risk assessment
            air_quality = None
            try:
                air_quality = self.weather.get_air_quality(center_lat, center_lon)
            except:
                pass

            # Step 7: Calculate climate risks
            flood_risk = self.risk_calculator.calculate_flood_risk(
                weather_data, land_cover, forecast_data
            )
            heat_risk = self.risk_calculator.calculate_heat_risk(
                weather_data, land_cover
            )
            drought_risk = self.risk_calculator.calculate_drought_risk(
                weather_data, land_cover, forecast_data
            )
            
            # Step 8: Calculate Urbanisation Risk Score
            urs_result = self.urbanisation_risk_calculator.calculate_urbanisation_risk(
                land_cover, None, air_quality
            )

            # Step 9: Calculate Environmental Sustainability Index
            esi_result = self.urbanisation_risk_calculator.calculate_esi(
                land_cover, air_quality
            )

            # Step 10: Compile results as JSON
            result = {
                'city': location,
                'coordinates': {
                    'lat': round(center_lat, 6),
                    'lon': round(center_lon, 6)
                },
                'pixel_counts': {
                    'water': pixel_counts_raw.get(0, 0),
                    'trees': pixel_counts_raw.get(1, 0),
                    'grass': pixel_counts_raw.get(2, 0),
                    'flooded_vegetation': pixel_counts_raw.get(3, 0),
                    'crops': pixel_counts_raw.get(4, 0),
                    'shrub_scrub': pixel_counts_raw.get(5, 0),
                    'built_area': pixel_counts_raw.get(6, 0),
                    'bare_ground': pixel_counts_raw.get(7, 0),
                    'snow_ice': pixel_counts_raw.get(8, 0)
                },
                'percentages': {
                    'urban': round(land_cover.urban, 2),
                    'forest': round(land_cover.forest, 2),
                    'vegetation': round(land_cover.vegetation, 2),
                    'water': round(land_cover.water, 2),
                    'bare': round(land_cover.bare, 2)
                },
                'date_of_satellite_image': image_date,
                'bounding_box': {
                    'min_lon': round(bbox.min_lon, 6),
                    'min_lat': round(bbox.min_lat, 6),
                    'max_lon': round(bbox.max_lon, 6),
                    'max_lat': round(bbox.max_lat, 6)
                },
                'weather': {
                    'temperature': round(weather_data.temperature, 2),
                    'humidity': round(weather_data.humidity, 2),
                    'precipitation': round(weather_data.precipitation, 2),
                    'wind_speed': round(weather_data.wind_speed, 2),
                    'pressure': round(weather_data.pressure, 2)
                },
                'climate_risks': {
                    'flood': flood_risk,
                    'heat': heat_risk,
                    'drought': drought_risk
                },
                'urbanisation_risk': urs_result,
                'esi': esi_result,
                'timestamp': datetime.now().isoformat()
            }
            
            return result
        except Exception as e:
            raise RuntimeError(f"Analysis failed: {str(e)}")

    def analyze_polygon(self, geojson_geometry: Dict, start_date: str = None,
                       end_date: str = None) -> Dict:
        """
        Analyze a custom GeoJSON polygon
        """
        try:
            # Step 1: Convert GeoJSON to Earth Engine geometry
            ee_geometry = ee.Geometry(geojson_geometry)

            # Get centroid and bbox
            centroid = ee_geometry.centroid().getInfo()['coordinates']
            center_lon, center_lat = centroid

            bbox_info = ee_geometry.bounds().getInfo()['coordinates'][0]
            lons = [c[0] for c in bbox_info]
            lats = [c[1] for c in bbox_info]
            bbox = BoundingBox(
                min_lon=min(lons),
                min_lat=min(lats),
                max_lon=max(lons),
                max_lat=max(lats)
            )

            # Step 2: Get Sentinel-2 image for polygon
            s2_composite, image_date = self.ee_service.get_sentinel2_sr_composite(
                ee_geometry, bbox, start_date, end_date
            )

            if s2_composite is None:
                raise RuntimeError("No satellite data available for this area.")

            # Step 3: Spectral analysis
            s2_with_indices = self.ee_service.calculate_spectral_indices(s2_composite)
            classified_image = self.ee_service.classify_land_cover_spectral(s2_with_indices)

            # Step 4: Area calculation
            total_area_m2 = ee_geometry.area().getInfo()
            area_by_class = self.ee_service.calculate_area_by_class_pixelarea(
                classified_image, ee_geometry, scale=10
            )

            land_cover = self.spectral_classifier.aggregate_areas_to_percentages(
                area_by_class, total_area_m2
            )

            # Step 5: Weather and risks
            weather_data = self.weather.get_weather_data(center_lat, center_lon)
            air_quality = None
            try:
                air_quality = self.weather.get_air_quality(center_lat, center_lon)
            except:
                pass

            flood_risk = self.risk_calculator.calculate_flood_risk(weather_data, land_cover)
            heat_risk = self.risk_calculator.calculate_heat_risk(weather_data, land_cover)
            drought_risk = self.risk_calculator.calculate_drought_risk(weather_data, land_cover)

            urs_result = self.urbanisation_risk_calculator.calculate_urbanisation_risk(
                land_cover, None, air_quality
            )

            esi_result = self.urbanisation_risk_calculator.calculate_esi(
                land_cover, air_quality
            )

            carbon_result = self.carbon_calculator.calculate_carbon_impact(
                land_cover, total_area_m2 / 1e6
            )

            return {
                'area_name': 'Custom Polygon',
                'coordinates': {'lat': center_lat, 'lon': center_lon},
                'landcover_percentages': {
                    'urban': round(land_cover.urban, 2),
                    'forest': round(land_cover.forest, 2),
                    'vegetation': round(land_cover.vegetation, 2),
                    'water': round(land_cover.water, 2),
                    'bare': round(land_cover.bare, 2)
                },
                'area_km2': round(total_area_m2 / 1e6, 2),
                'satellite_date': image_date,
                'flood_risk': flood_risk,
                'heat_risk': heat_risk,
                'drought_risk': drought_risk,
                'urbanisation_risk': urs_result,
                'esi': esi_result,
                'carbon_analysis': carbon_result,
                'weather': {
                    'temperature': round(weather_data.temperature, 2),
                    'humidity': round(weather_data.humidity, 2)
                }
            }
        except Exception as e:
            raise RuntimeError(f"Polygon analysis failed: {str(e)}")
