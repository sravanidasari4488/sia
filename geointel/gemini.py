import os
from typing import Dict, Optional
from datetime import datetime
from .models import AirQualityData, LandCoverResult, WeatherData


class GeminiCropRecommendationService:
    """Service to get crop suitability recommendations using Google Gemini API"""
    
    def __init__(self, api_key: Optional[str] = None):
        """
        Initialize Gemini API service
        
        Args:
            api_key: Google Gemini API key (optional, can be set via env var)
        """
        self.api_key = api_key or os.getenv('GEMINI_API_KEY')
        if not self.api_key:
            raise ValueError("Gemini API key is required. Set GEMINI_API_KEY environment variable.")
        
        try:
            import google.generativeai as genai
            genai.configure(api_key=self.api_key)
            self.genai = genai
            # Use Gemini Flash for faster responses
            # Try gemini-1.5-flash (most reliable), fallback to gemini-pro
            try:
                self.model = genai.GenerativeModel('gemini-1.5-flash')
            except:
                try:
                    # Try experimental 2.0 if available
                    self.model = genai.GenerativeModel('gemini-2.0-flash-exp')
                except:
                    self.model = genai.GenerativeModel('gemini-pro')
        except ImportError:
            raise ImportError("google-generativeai package is required. Install with: pip install google-generativeai")
    
    def get_crop_recommendations(self, location: str, lat: float, lon: float,
                                land_cover: LandCoverResult,
                                weather_data: Optional[WeatherData] = None) -> Dict:
        """
        Get crop suitability recommendations for a region using Gemini API
        
        Args:
            location: Location name
            lat: Latitude
            lon: Longitude
            land_cover: Land cover classification results
            weather_data: Optional weather data
            
        Returns:
            Dictionary with crop recommendations and analysis
        """
        try:
            # Prepare context for Gemini
            context = self._prepare_context(location, lat, lon, land_cover, weather_data)
            
            # Create prompt for Gemini
            prompt = f"""You are an agricultural expert analyzing crop suitability for a specific region.

Location: {location}
Coordinates: {lat}, {lon}

Land Cover Analysis:
- Urban/Built-up: {land_cover.urban:.2f}%
- Vegetation: {land_cover.vegetation:.2f}%
- Forest: {land_cover.forest:.2f}%
- Water: {land_cover.water:.2f}%

"""
            
            if weather_data:
                prompt += f"""Weather Conditions:
- Temperature: {weather_data.temperature:.1f}°C
- Humidity: {weather_data.humidity:.1f}%
- Precipitation: {weather_data.precipitation:.1f} mm
- Wind Speed: {weather_data.wind_speed:.1f} m/s

"""
            
            prompt += """Based on this satellite image analysis and regional data, provide:

1. Top 5 most suitable crops for this region (considering climate, soil type typical for this location, and land cover)
2. For each crop, provide:
   - Suitability score (1-10)
   - Best growing season
   - Key requirements (water, temperature, soil type)
   - Expected yield potential
   - Any challenges or considerations

3. General agricultural recommendations for this region

Format your response as a clear, structured analysis suitable for farmers and agricultural planners.
Be specific and practical in your recommendations."""

            # Call Gemini API
            response = self.model.generate_content(prompt)
            
            # Extract text from response
            if hasattr(response, 'text'):
                recommendations_text = response.text
            elif hasattr(response, 'candidates') and len(response.candidates) > 0:
                recommendations_text = response.candidates[0].content.parts[0].text
            else:
                recommendations_text = str(response)
            
            return {
                'location': location,
                'coordinates': {'lat': lat, 'lon': lon},
                'recommendations': recommendations_text,
                'land_cover_summary': {
                    'urban': round(land_cover.urban, 2),
                    'vegetation': round(land_cover.vegetation, 2),
                    'forest': round(land_cover.forest, 2),
                    'water': round(land_cover.water, 2),
                    'bare': round(land_cover.bare, 2)
                },
                'weather_summary': {
                    'temperature': round(weather_data.temperature, 1) if weather_data else None,
                    'precipitation': round(weather_data.precipitation, 1) if weather_data else None
                } if weather_data else None
            }
            
        except Exception as e:
            raise RuntimeError(f"Failed to get crop recommendations from Gemini API: {str(e)}")
    
    def _prepare_context(self, location: str, lat: float, lon: float,
                        land_cover: LandCoverResult,
                        weather_data: Optional[WeatherData] = None) -> Dict:
        """Prepare context dictionary for API calls"""
        return {
            'location': location,
            'coordinates': (lat, lon),
            'land_cover': {
                'urban': land_cover.urban,
                'vegetation': land_cover.vegetation,
                'forest': land_cover.forest,
                'water': land_cover.water
            },
            'weather': {
                'temperature': weather_data.temperature if weather_data else None,
                'precipitation': weather_data.precipitation if weather_data else None,
                'humidity': weather_data.humidity if weather_data else None
            } if weather_data else None
        }
    
    def generate_ai_insights(self, location: str, lat: float, lon: float,
                            land_cover: LandCoverResult,
                            weather_data: Optional[WeatherData] = None,
                            climate_risks: Optional[Dict] = None,
                            air_quality: Optional[AirQualityData] = None,
                            urbanisation_risk: Optional[Dict] = None) -> Dict:
        """
        Generate AI-powered insights using Gemini 2.5 Flash
        
        Provides natural language explanations and actionable insights based on analysis data.
        
        Args:
            location: Location name
            lat: Latitude
            lon: Longitude
            land_cover: Land cover classification results
            weather_data: Optional weather data
            climate_risks: Optional climate risk assessment
            air_quality: Optional air quality data
            urbanisation_risk: Optional urbanisation risk score
            
        Returns:
            Dictionary with AI-generated insights
        """
        try:
            prompt = f"""You are an expert geospatial analyst providing insights for a satellite-based analysis of {location}.

ANALYSIS DATA:
- Location: {location} ({lat}, {lon})
- Land Cover: Urban {land_cover.urban:.1f}%, Forest {land_cover.forest:.1f}%, Vegetation {land_cover.vegetation:.1f}%, Water {land_cover.water:.1f}%
"""

            if weather_data:
                prompt += f"""
- Current Weather: {weather_data.temperature:.1f}°C, {weather_data.precipitation:.1f}mm precipitation, {weather_data.humidity:.1f}% humidity
"""

            if climate_risks:
                prompt += f"""
- Climate Risks: Flood Risk: {climate_risks.get('flood', 'N/A')}, Heat Risk: {climate_risks.get('heat', 'N/A')}, Drought Risk: {climate_risks.get('drought', 'N/A')}
"""

            if air_quality:
                prompt += f"""
- Air Quality: AQI {air_quality.aqi} ({air_quality.aqi_level}), PM2.5: {air_quality.pm25:.1f} μg/m³
"""

            if urbanisation_risk:
                urs = urbanisation_risk.get('urs_score', 0)
                risk_level = urbanisation_risk.get('risk_level', 'Unknown')
                prompt += f"""
- Urbanisation Risk: {urs:.2f} ({risk_level})
"""

            prompt += """

Provide a comprehensive analysis with:

1. KEY INSIGHTS (3-4 bullet points highlighting the most important findings)
2. ENVIRONMENTAL ASSESSMENT (What does the land cover tell us about environmental health?)
3. RISK ANALYSIS (What are the main concerns and why?)
4. RECOMMENDATIONS (3-5 actionable recommendations for policymakers, urban planners, or residents)
5. FUTURE OUTLOOK (What trends should be monitored?)

Be specific, data-driven, and practical. Write in clear, professional language suitable for decision-makers.
Keep each section concise (2-3 sentences). Use Indian context when relevant (e.g., mention Indian cities, climate patterns, etc.).
"""

            # Call Gemini API
            response = self.model.generate_content(
                prompt,
                generation_config={
                    'temperature': 0.7,
                    'top_p': 0.95,
                    'top_k': 40,
                    'max_output_tokens': 1024,
                }
            )
            
            # Extract text from response
            if hasattr(response, 'text'):
                insights_text = response.text
            elif hasattr(response, 'candidates') and len(response.candidates) > 0:
                insights_text = response.candidates[0].content.parts[0].text
            else:
                insights_text = str(response)
            
            return {
                'location': location,
                'coordinates': {'lat': lat, 'lon': lon},
                'insights': insights_text,
                'generated_at': datetime.now().isoformat(),
                'model': 'gemini-1.5-flash'
            }
            
        except Exception as e:
            raise RuntimeError(f"Failed to generate AI insights: {str(e)}")
    
    def generate_ai_insights_from_location(self, location: str, geocoding_service=None) -> Dict:
        """
        Generate AI-powered insights directly from location using Gemini API
        WITHOUT requiring Sentinel-2 analysis
        
        Uses Gemini's knowledge to analyze the area based on location name and coordinates.
        
        Args:
            location: Location name (e.g., "Andheri West, Mumbai")
            geocoding_service: Optional GeocodingService instance for geocoding
            
        Returns:
            Dictionary with AI-generated insights
        """
        try:
            # Geocode location to get coordinates
            if geocoding_service:
                results = geocoding_service.geocode(location)
            else:
                # Fallback: try to parse as coordinates or use OpenCage directly
                from .geocoding import GeocodingService
                import os
                opencage_key = os.getenv('OPENCAGE_API_KEY')
                if not opencage_key:
                    raise ValueError("Geocoding service not available. Please provide geocoding_service or set OPENCAGE_API_KEY")
                geocoding_service = GeocodingService(opencage_key)
                results = geocoding_service.geocode(location)
            
            if not results:
                raise ValueError(f"Location '{location}' not found")
            
            geometry = results[0]['geometry']
            lat, lon = geometry['lat'], geometry['lng']
            
            # Get weather data for context (if available)
            weather_context = "Weather data unavailable."
            try:
                # Try to get weather data - this requires WeatherService to be available
                # We'll handle this gracefully if it's not available
                import os
                openweather_key = os.getenv('OPENWEATHER_API_KEY')
                if openweather_key:
                    # Create a temporary weather service instance
                    from .weather import WeatherService
                    weather_service = WeatherService(openweather_key)
                    weather_data = weather_service.get_weather_data(lat, lon)
                    weather_context = f"""
Current Weather Conditions:
- Temperature: {weather_data.temperature:.1f}°C
- Humidity: {weather_data.humidity:.1f}%
- Precipitation: {weather_data.precipitation:.1f} mm
- Wind Speed: {weather_data.wind_speed:.1f} m/s
- Pressure: {weather_data.pressure:.1f} hPa
"""
            except Exception as e:
                # Weather data is optional, continue without it
                weather_context = "Weather data unavailable."
            
            # Create comprehensive prompt for Gemini
            prompt = f"""You are an expert geospatial and urban planning analyst. Analyze the following location and provide comprehensive insights.

LOCATION INFORMATION:
- Location: {location}
- Coordinates: {lat:.4f}, {lon:.4f}
- Region: India

{weather_context}

Based on your knowledge of this location, its geography, urban development patterns, environmental characteristics, and regional context, provide:

1. KEY INSIGHTS (3-4 bullet points about the area's characteristics, development status, and notable features)

2. LAND USE ASSESSMENT (What is the typical land use pattern? Urban, suburban, industrial, residential, commercial, agricultural, or mixed?)

3. ENVIRONMENTAL CHARACTERISTICS (Green spaces, water bodies, air quality concerns, climate patterns typical for this area)

4. URBAN DEVELOPMENT STATUS (Level of urbanization, infrastructure, population density patterns, growth trends)

5. RISK FACTORS (Environmental risks, climate risks, urban challenges specific to this location)

6. RECOMMENDATIONS (3-5 actionable recommendations for:
   - Urban planners
   - Environmental management
   - Residents
   - Policy makers)

7. FUTURE OUTLOOK (What trends should be monitored? What changes are likely?)

Be specific, data-driven, and practical. Use your knowledge of Indian cities, geography, and urban patterns.
Write in clear, professional language suitable for decision-makers.
Keep each section concise (2-3 sentences).
Mention specific characteristics of this location if you know them.
"""

            # Call Gemini API
            response = self.model.generate_content(
                prompt,
                generation_config={
                    'temperature': 0.7,
                    'top_p': 0.95,
                    'top_k': 40,
                    'max_output_tokens': 1500,
                }
            )
            
            # Extract text from response
            if hasattr(response, 'text'):
                insights_text = response.text
            elif hasattr(response, 'candidates') and len(response.candidates) > 0:
                insights_text = response.candidates[0].content.parts[0].text
            else:
                insights_text = str(response)
            
            return {
                'location': location,
                'coordinates': {'lat': lat, 'lon': lon},
                'insights': insights_text,
                'generated_at': datetime.now().isoformat(),
                'model': 'gemini-1.5-flash',
                'source': 'Location-based analysis (no satellite data required)',
                'weather_available': 'weather_context' in locals() and weather_context != "Weather data unavailable."
            }
            
        except Exception as e:
            raise RuntimeError(f"Failed to generate AI insights from location: {str(e)}")
