import requests
from typing import Dict, List
from datetime import datetime


class DisasterService:
    """Handle real-time natural disaster data from government and satellite feeds"""
    
    def __init__(self, openweather_key: str):
        self.openweather_key = openweather_key
    
    def get_earthquakes(self, lat: float, lon: float, max_radius_km: int = 500, days: int = 7) -> List[Dict]:
        """
        Fetch live earthquake data from USGS
        
        Args:
            lat: Latitude of locality
            lon: Longitude of locality
            max_radius_km: Maximum radius in km (default 500km)
            days: Number of days to look back (default 7)
            
        Returns:
            List of earthquake dictionaries
        """
        try:
            from datetime import datetime, timedelta
            
            # Calculate start time (now - days)
            start_time = (datetime.now() - timedelta(days=days)).strftime('%Y-%m-%dT%H:%M:%S')
            
            url = "https://earthquake.usgs.gov/fdsnws/event/1/query"
            params = {
                'format': 'geojson',
                'latitude': lat,
                'longitude': lon,
                'maxradiuskm': max_radius_km,
                'starttime': start_time,
                'minmagnitude': 4.0  # Only significant earthquakes
            }
            
            response = requests.get(url, params=params, timeout=10)
            if response.status_code != 200:
                return []
            
            data = response.json()
            earthquakes = []
            
            if 'features' in data:
                for feature in data['features']:
                    props = feature.get('properties', {})
                    geom = feature.get('geometry', {})
                    coords = geom.get('coordinates', [])
                    
                    if len(coords) >= 2:
                        eq_lon, eq_lat = coords[0], coords[1]
                        
                        # Calculate distance from locality
                        distance_km = self._calculate_distance(lat, lon, eq_lat, eq_lon)
                        
                        # Filter: only show events within 300-500 km
                        if 300 <= distance_km <= 500:
                            # Parse time
                            time_ms = props.get('time', 0)
                            event_time = datetime.fromtimestamp(time_ms / 1000)
                            time_ago = self._format_time_ago(event_time)
                            
                            earthquakes.append({
                                'type': 'earthquake',
                                'title': f"Earthquake M{props.get('mag', 0):.1f}",
                                'severity': self._get_earthquake_severity(props.get('mag', 0)),
                                'distance_km': round(distance_km, 0),
                                'time': time_ago,
                                'source': 'USGS',
                                'magnitude': props.get('mag', 0),
                                'timestamp': event_time.isoformat()
                            })
            
            return earthquakes
            
        except Exception as e:
            # Return empty list on error, don't block the analysis
            return []
    
    def get_cyclones(self, lat: float, lon: float) -> List[Dict]:
        """
        Fetch live cyclone/storm data from NOAA
        
        Args:
            lat: Latitude of locality
            lon: Longitude of locality
            
        Returns:
            List of cyclone dictionaries
        """
        try:
            url = "https://www.nhc.noaa.gov/CurrentStorms.json"
            response = requests.get(url, timeout=10)
            if response.status_code != 200:
                return []
            
            data = response.json()
            cyclones = []
            
            # NOAA JSON structure may vary, try to parse it
            if isinstance(data, dict):
                storms = data.get('storms', []) or data.get('activeStorms', [])
                
                for storm in storms:
                    # Try to get storm position
                    storm_lat = storm.get('lat') or storm.get('latitude')
                    storm_lon = storm.get('lon') or storm.get('longitude')
                    
                    if storm_lat and storm_lon:
                        distance_km = self._calculate_distance(lat, lon, storm_lat, storm_lon)
                        
                        # Filter: only show storms within 500 km
                        if distance_km <= 500:
                            name = storm.get('name') or storm.get('stormName', 'Unnamed Storm')
                            category = storm.get('category') or storm.get('intensity', 'Unknown')
                            
                            # Try to get forecast time
                            forecast_time = storm.get('forecastTime') or storm.get('expectedLandfall')
                            time_str = self._format_cyclone_time(forecast_time)
                            
                            cyclones.append({
                                'type': 'cyclone',
                                'title': f"Cyclone {name}",
                                'severity': self._get_cyclone_severity(category),
                                'distance_km': round(distance_km, 0),
                                'time': time_str,
                                'source': 'NOAA',
                                'category': category
                            })
            
            return cyclones
            
        except Exception as e:
            # Return empty list on error
            return []
    
    def get_weather_alerts(self, lat: float, lon: float) -> List[Dict]:
        """
        Fetch weather alerts from OpenWeather OneCall API
        
        Args:
            lat: Latitude of locality
            lon: Longitude of locality
            
        Returns:
            List of weather alert dictionaries
        """
        try:
            # Try OneCall API 3.0 first (requires subscription)
            url = "https://api.openweathermap.org/data/3.0/onecall"
            params = {
                'lat': lat,
                'lon': lon,
                'appid': self.openweather_key,
                'exclude': 'minutely,hourly,daily'
            }
            
            response = requests.get(url, params=params, timeout=10)
            
            # If 3.0 fails, try 2.5 (free tier, but may not have alerts)
            if response.status_code != 200:
                url = "https://api.openweathermap.org/data/2.5/onecall"
                response = requests.get(url, params=params, timeout=10)
            
            if response.status_code != 200:
                return []
            
            data = response.json()
            alerts = []
            
            if 'alerts' in data and data['alerts']:
                for alert in data['alerts']:
                    event = alert.get('event', '').lower()
                    description = alert.get('description', '')
                    
                    # Filter for relevant disaster types
                    if any(keyword in event for keyword in ['flood', 'rain', 'heat', 'storm', 'wind', 'tornado', 'warning']):
                        severity = self._get_alert_severity(alert.get('severity', ''))
                        
                        alerts.append({
                            'type': 'weather_alert',
                            'title': alert.get('event', 'Weather Alert'),
                            'severity': severity,
                            'distance_km': 0,  # Local alert
                            'time': 'Active',
                            'source': 'OpenWeather',
                            'description': description[:200] if description else 'Weather alert active'
                        })
            
            return alerts
            
        except Exception as e:
            # Return empty list on error (don't block analysis)
            return []
    
    def get_all_disasters(self, lat: float, lon: float) -> List[Dict]:
        """
        Fetch all disaster data in parallel
        
        Args:
            lat: Latitude of locality
            lon: Longitude of locality
            
        Returns:
            Combined list of all disasters
        """
        import concurrent.futures
        
        all_disasters = []
        
        # Fetch all disaster types in parallel
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
            future_eq = executor.submit(self.get_earthquakes, lat, lon)
            future_cyc = executor.submit(self.get_cyclones, lat, lon)
            future_weather = executor.submit(self.get_weather_alerts, lat, lon)
            
            try:
                all_disasters.extend(future_eq.result(timeout=10))
            except:
                pass
            
            try:
                all_disasters.extend(future_cyc.result(timeout=10))
            except:
                pass
            
            try:
                all_disasters.extend(future_weather.result(timeout=10))
            except:
                pass
        
        return all_disasters
    
    def _calculate_distance(self, lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        """Calculate distance between two points in km using Haversine formula"""
        from math import radians, sin, cos, sqrt, atan2
        
        R = 6371  # Earth radius in km
        
        lat1_rad = radians(lat1)
        lat2_rad = radians(lat2)
        delta_lat = radians(lat2 - lat1)
        delta_lon = radians(lon2 - lon1)
        
        a = sin(delta_lat / 2)**2 + cos(lat1_rad) * cos(lat2_rad) * sin(delta_lon / 2)**2
        c = 2 * atan2(sqrt(a), sqrt(1 - a))
        
        return R * c
    
    def _format_time_ago(self, event_time: datetime) -> str:
        """Format time as 'X hours/days ago'"""
        now = datetime.now()
        diff = now - event_time
        
        if diff.days > 0:
            return f"{diff.days} day{'s' if diff.days > 1 else ''} ago"
        elif diff.seconds >= 3600:
            hours = diff.seconds // 3600
            return f"{hours} hour{'s' if hours > 1 else ''} ago"
        else:
            minutes = diff.seconds // 60
            return f"{minutes} minute{'s' if minutes > 1 else ''} ago"
    
    def _format_cyclone_time(self, forecast_time) -> str:
        """Format cyclone forecast time"""
        if not forecast_time:
            return "Active"
        
        try:
            if isinstance(forecast_time, str):
                # Try to parse ISO format
                forecast_dt = datetime.fromisoformat(forecast_time.replace('Z', '+00:00'))
                now = datetime.now(forecast_dt.tzinfo) if forecast_dt.tzinfo else datetime.now()
                diff = forecast_dt - now
                
                if diff.total_seconds() > 0:
                    hours = int(diff.total_seconds() / 3600)
                    return f"Expected in {hours} hours"
                else:
                    return "Active"
        except:
            pass
        
        return "Active"
    
    def _get_earthquake_severity(self, magnitude: float) -> str:
        """Determine earthquake severity"""
        if magnitude >= 7.0:
            return "High"
        elif magnitude >= 5.5:
            return "Medium"
        else:
            return "Low"
    
    def _get_cyclone_severity(self, category: str) -> str:
        """Determine cyclone severity"""
        if isinstance(category, (int, float)):
            if category >= 3:
                return "High"
            elif category >= 1:
                return "Medium"
            else:
                return "Low"
        
        category_str = str(category).upper()
        if 'MAJOR' in category_str or 'CATEGORY 3' in category_str or 'CATEGORY 4' in category_str or 'CATEGORY 5' in category_str:
            return "High"
        elif 'CATEGORY 1' in category_str or 'CATEGORY 2' in category_str:
            return "Medium"
        else:
            return "Low"
    
    def _get_alert_severity(self, severity: str) -> str:
        """Determine weather alert severity"""
        severity_lower = str(severity).lower()
        if 'extreme' in severity_lower or 'severe' in severity_lower:
            return "High"
        elif 'moderate' in severity_lower:
            return "Medium"
        else:
            return "Low"
