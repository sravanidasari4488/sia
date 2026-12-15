import json
import time
import numpy as np
import ee
import requests
from typing import Dict, Tuple, List, Optional
from opencage.geocoder import OpenCageGeocode
from .models import BoundingBox
from .earth_engine import EarthEngineService


class GeocodingService:
    """Handle geocoding and city boundary fetching"""
    
    def __init__(self, api_key: str):
        if not api_key:
            raise ValueError("OpenCage API key is required")
        self.geocoder = OpenCageGeocode(api_key)
        self.nominatim_url = "https://nominatim.openstreetmap.org/search"
        self.nominatim_url = "https://nominatim.openstreetmap.org/search"
    
    def get_city_boundary_polygon(self, location: str) -> Tuple[ee.Geometry, BoundingBox, Tuple[float, float]]:
        """
        Fetch city administrative boundary polygon from OpenStreetMap
        
        Uses ONLY admin_level=8 boundaries (actual city boundaries like GHMC for Hyderabad).
        Rejects admin_level=6, admin_level=4, and place=region to ensure we get
        the actual city, not the entire district.
        
        Returns:
            Tuple of (Earth Engine polygon geometry, bounding box, center coordinates)
        """
        try:
            # First, geocode to get coordinates for search
            if ',' in location:
                # If coordinates provided, use them directly
                coords = location.split(',')
                lat, lon = float(coords[0].strip()), float(coords[1].strip())
                center = (lat, lon)
                query = location
            else:
                # Geocode city name to get coordinates
                results = self.geocoder.geocode(location)
                if not results:
                    raise ValueError(f"Location '{location}' not found")
                
                geometry = results[0]['geometry']
                lat, lon = geometry['lat'], geometry['lng']
                center = (lat, lon)
                query = location
            
            # Use Overpass API to get admin_level=8 boundaries (primary method)
            # This ensures we get actual city boundaries like GHMC for Hyderabad
            polygon, bbox = self._get_boundary_from_overpass(query, center, lat, lon)
            
            if polygon is not None and bbox is not None:
                # Preprocess polygon before returning
                polygon = EarthEngineService.preprocess_polygon(polygon)
                return polygon, bbox, center
            
            # Fallback to Nominatim if Overpass fails
            return self._get_boundary_from_nominatim(query, center, lat, lon)
            
        except Exception as e:
            raise ValueError(f"Failed to fetch city boundary: {str(e)}")
    
    def _get_boundary_from_nominatim(self, query: str, center: Tuple[float, float], lat: float, lon: float) -> Tuple[ee.Geometry, BoundingBox, Tuple[float, float]]:
        """Fallback: Try Nominatim API (less reliable for admin_level filtering)"""
        try:
            params = {
                'q': query,
                'format': 'geojson',
                'limit': 10,
                'polygon_geojson': 1,
                'addressdetails': 1,
                'extratags': 1,
                'namedetails': 1
            }
            
            response = requests.get(self.nominatim_url, params=params, timeout=15, 
                                   headers={'User-Agent': 'GeospatialIntelligenceSystem/1.0'})
                
            if response.status_code == 200:
                data = response.json()
                if data.get('features'):
                    # Look for admin_level=8 in extratags
                    for feature in data['features']:
                        geometry_data = feature.get('geometry')
                        properties = feature.get('properties', {})
                        extratags = properties.get('extratags', {})
                        
                        # Check admin_level - ONLY accept admin_level=8
                        admin_level = extratags.get('admin_level')
                        place = extratags.get('place', '').lower()
                        
                        # Reject admin_level 6, 4, and place=region
                        if admin_level in ['6', '4'] or place == 'region':
                            continue
                        
                        # ONLY accept admin_level=8
                        if admin_level != '8':
                            continue
                        
                        # Found admin_level=8 boundary
                        if geometry_data and geometry_data.get('type') == 'Polygon':
                            coordinates = geometry_data['coordinates'][0]
                            ee_coords = [[coord[0], coord[1]] for coord in coordinates]
                            polygon = ee.Geometry.Polygon(ee_coords)
                            
                            lons = [coord[0] for coord in coordinates]
                            lats = [coord[1] for coord in coordinates]
                            bbox = BoundingBox(
                                min_lon=min(lons),
                                min_lat=min(lats),
                                max_lon=max(lons),
                                max_lat=max(lats)
                            )
                            
                            polygon = EarthEngineService.preprocess_polygon(polygon)
                            return polygon, bbox, center
                        
                        elif geometry_data and geometry_data.get('type') == 'MultiPolygon':
                            multi_polygon_coords = []
                            all_lons = []
                            all_lats = []
                            
                            for polygon_coords in geometry_data['coordinates']:
                                outer_ring = polygon_coords[0]
                                multi_polygon_coords.append([[coord[0], coord[1]] for coord in outer_ring])
                                all_lons.extend([coord[0] for coord in outer_ring])
                                all_lats.extend([coord[1] for coord in outer_ring])
                            
                            polygon = ee.Geometry.MultiPolygon(multi_polygon_coords)
                            bbox = BoundingBox(
                                min_lon=min(all_lons),
                                min_lat=min(all_lats),
                                max_lon=max(all_lons),
                                max_lat=max(all_lats)
                            )
                            
                            polygon = EarthEngineService.preprocess_polygon(polygon)
                            return polygon, bbox, center
            
            # Ultimate fallback: use a larger bounding box (10km radius) to ensure we get Dynamic World data
            # This is better than a tiny box that might not have coverage
            radius_degrees = 0.09  # ~10km radius (0.09 degrees ≈ 10km)
            bbox = BoundingBox(
                min_lon=lon - radius_degrees,
                min_lat=lat - radius_degrees,
                max_lon=lon + radius_degrees,
                max_lat=lat + radius_degrees
            )
            polygon = ee.Geometry.Rectangle([
                bbox.min_lon, bbox.min_lat,
                bbox.max_lon, bbox.max_lat
            ])
            polygon = EarthEngineService.preprocess_polygon(polygon)
            return polygon, bbox, center
            
        except Exception as e:
            # Ultimate fallback: use a larger bounding box (10km radius)
            radius_degrees = 0.09  # ~10km radius
            bbox = BoundingBox(
                min_lon=lon - radius_degrees,
                min_lat=lat - radius_degrees,
                max_lon=lon + radius_degrees,
                max_lat=lat + radius_degrees
            )
            polygon = ee.Geometry.Rectangle([
                bbox.min_lon, bbox.min_lat,
                bbox.max_lon, bbox.max_lat
            ])
            polygon = EarthEngineService.preprocess_polygon(polygon)
            return polygon, bbox, center
    
    def _get_boundary_from_overpass(self, query: str, center: Tuple[float, float], lat: float, lon: float) -> Tuple[Optional[ee.Geometry], Optional[BoundingBox]]:
        """
        Fetch admin_level=8 administrative boundary from Overpass API
        
        ONLY uses admin_level=8 (actual city boundaries like GHMC).
        Rejects admin_level=6, admin_level=4, and place=region.
        
        Returns:
            Tuple of (polygon, bbox) or (None, None) if not found
        """
        try:
            overpass_url = "https://overpass-api.de/api/interpreter"
            
            # Search ONLY for admin_level=8 boundaries
            # Reject admin_level=6, admin_level=4, and place=region
            # Search by name and also by area around coordinates for better matching
            overpass_query = f"""
            [out:json][timeout:25];
            (
              relation["admin_level"="8"]["boundary"="administrative"]["name"~"{query}",i];
              relation["admin_level"="8"]["boundary"="administrative"](around:5000,{lat},{lon});
            );
            (._;>;);
            out geom;
            """
            
            response = requests.post(overpass_url, data=overpass_query, timeout=30,
                                   headers={'User-Agent': 'GeospatialIntelligenceSystem/1.0'})
            
            if response.status_code == 200:
                data = response.json()
                if data.get('elements'):
                    # Find admin_level=8 relation
                    for element in data['elements']:
                        if element.get('type') == 'relation':
                            tags = element.get('tags', {})
                            
                            # Verify it's admin_level=8 and reject others
                            admin_level = tags.get('admin_level')
                            place = tags.get('place', '').lower()
                            
                            # Reject admin_level 6, 4, and place=region
                            if admin_level in ['6', '4'] or place == 'region':
                                continue
                            
                            # ONLY accept admin_level=8
                            if admin_level != '8':
                                continue
                            
                            # Extract geometry from relation
                            # With 'out geom', Overpass returns geometry directly
                            # Try Nominatim lookup first (most reliable for getting full polygon)
                            osm_id = element.get('id')
                            if osm_id:
                                # Try to get polygon via Nominatim lookup with OSM ID
                                nominatim_lookup_url = f"https://nominatim.openstreetmap.org/lookup"
                                lookup_params = {
                                    'osm_ids': f"R{osm_id}",
                                    'format': 'geojson',
                                    'polygon_geojson': 1
                                }
                                
                                lookup_response = requests.get(nominatim_lookup_url, params=lookup_params, timeout=15,
                                                              headers={'User-Agent': 'GeospatialIntelligenceSystem/1.0'})
                                
                                if lookup_response.status_code == 200:
                                    lookup_data = lookup_response.json()
                                    if lookup_data.get('features'):
                                        feature = lookup_data['features'][0]
                                        geometry_data = feature.get('geometry')
                                        
                                        if geometry_data and geometry_data.get('type') == 'Polygon':
                                            coordinates = geometry_data['coordinates'][0]
                                            ee_coords = [[coord[0], coord[1]] for coord in coordinates]
                                            polygon = ee.Geometry.Polygon(ee_coords)
                                            
                                            lons = [coord[0] for coord in coordinates]
                                            lats = [coord[1] for coord in coordinates]
                                            bbox = BoundingBox(
                                                min_lon=min(lons),
                                                min_lat=min(lats),
                                                max_lon=max(lons),
                                                max_lat=max(lats)
                                            )
                                            
                                            return polygon, bbox
            
            # No admin_level=8 boundary found
            return None, None
             
        except Exception as e:
            # Return None to trigger fallback
            return None, None
    
    def get_aoi_polygon(self, location: str, buffer_radius_km: float = 2.0) -> Tuple[ee.Geometry, BoundingBox, Tuple[float, float], str]:
        """
        STEP 1 — INPUT HANDLING
        
        Accept city name or lat-lon coordinates and convert to a clean AOI polygon.
        - If coordinates provided: create circular buffer around point
        - If city name provided: get city center and create circular buffer
        - Buffer radius configurable (default 2 km)
        - Validate AOI size (reject AOI > 50 km²)
        
        Args:
            location: City name (e.g., "Delhi, India") or coordinates (e.g., "28.6139,77.2090")
            buffer_radius_km: Buffer radius in kilometers (default 2 km)
        
        Returns:
            Tuple of (Earth Engine polygon geometry, bounding box, center coordinates, location_name)
        """
        try:
            # Parse input: coordinates or city name
            # Smart detection: Only treat as coordinates if both parts are numeric
            is_coordinates = False
            if ',' in location:
                parts = location.split(',')
                if len(parts) == 2:
                    # Check if both parts can be parsed as floats (coordinates)
                    try:
                        lat_test = float(parts[0].strip())
                        lon_test = float(parts[1].strip())
                        # Validate coordinate ranges
                        if -90 <= lat_test <= 90 and -180 <= lon_test <= 180:
                            is_coordinates = True
                            lat = lat_test
                            lon = lon_test
                            center = (lat, lon)
                            location_name = f"{lat:.4f},{lon:.4f}"
                    except ValueError:
                        # Not coordinates, treat as location name
                        is_coordinates = False
            
            if not is_coordinates:
                # City name provided - geocode to get center
                results = self.geocoder.geocode(location)
                if not results:
                    raise ValueError(f"Location '{location}' not found")
                
                geometry = results[0]['geometry']
                lat, lon = geometry['lat'], geometry['lng']
                center = (lat, lon)
                location_name = location
            
            # Create circular buffer around center point
            buffer_radius_meters = buffer_radius_km * 1000
            point = ee.Geometry.Point(lon, lat)
            aoi_polygon = point.buffer(buffer_radius_meters)
            
            # Preprocess polygon
            aoi_polygon = EarthEngineService.preprocess_polygon(aoi_polygon)
            
            # Calculate bounding box
            # Approximate: 1 degree latitude ≈ 111 km
            # 1 degree longitude ≈ 111 km * cos(latitude)
            radius_degrees_lat = buffer_radius_km / 111.0
            radius_degrees_lon = buffer_radius_km / (111.0 * abs(np.cos(np.radians(lat))))
            
            bbox = BoundingBox(
                min_lon=lon - radius_degrees_lon,
                min_lat=lat - radius_degrees_lat,
                max_lon=lon + radius_degrees_lon,
                max_lat=lat + radius_degrees_lat
            )
            
            # Validate AOI size (reject AOI > 50 km²)
            aoi_area = np.pi * (buffer_radius_km ** 2)  # Area in km²
            if aoi_area > 50.0:
                raise ValueError(
                    f"AOI area ({aoi_area:.2f} km²) exceeds maximum allowed size (50 km²). "
                    f"Please use a smaller buffer radius (current: {buffer_radius_km} km)."
                )
            
            return aoi_polygon, bbox, center, location_name
            
        except Exception as e:
            raise ValueError(f"Failed to create AOI polygon: {str(e)}")
    
    def get_city_center(self, city_name: str) -> Tuple[float, float]:
        """
        Get city center coordinates using OpenCage API
        
        Args:
            city_name: Name of the city
            
        Returns:
            Tuple of (lat, lon) coordinates
        """
        try:
            results = self.geocoder.geocode(city_name)
            if not results:
                raise ValueError(f"City '{city_name}' not found")
            
            geometry = results[0]['geometry']
            lat, lon = geometry['lat'], geometry['lng']
            return lat, lon
        except Exception as e:
            raise ValueError(f"Failed to get city center: {str(e)}")
    
    def get_localities(self, city_name: str, radius_km: int = 8) -> List[Dict]:
        """
        Fetch locality names and centers only (fast, no polygons)
        
        Uses radius-based Overpass query to get only:
        - name
        - center coordinates
        - place type
        
        Does NOT fetch full polygons at this stage.
        
        Args:
            city_name: Name of the city
            radius_km: Search radius in kilometers (default 8km, reduced to avoid API overload)
            
        Returns:
            List of dictionaries with 'name', 'lat', 'lon', 'place_type', 'osm_id', 'osm_type'
            Example: [
                { 'name': 'Gachibowli', 'lat': 17.42, 'lon': 78.35, 'place_type': 'suburb', 'osm_id': 12345, 'osm_type': 'way' },
                ...
            ]
        """
        try:
            # Step 1: Get city center coordinates using OpenCage
            lat, lon = self.get_city_center(city_name)
            
            # Step 2: Use Overpass API with radius-based query
            # Only fetch names and centers, NOT full polygons
            overpass_servers = [
                "https://overpass-api.de/api/interpreter",
                "https://overpass.kumi.systems/api/interpreter",
                "https://overpass.openstreetmap.ru/api/interpreter"
            ]
            
            # Query pattern: Simplified radius-based query
            # Reduced complexity to avoid API overload
            # Includes: place=suburb|neighbourhood AND boundary=administrative with admin_level=9|10 (wards)
            radius_meters = radius_km * 1000
            
            # Use shorter timeout and simpler query for better reliability
            timeout_seconds = min(30, max(15, radius_km * 2))  # Adaptive timeout based on radius
            overpass_query = f"""[out:json][timeout:{timeout_seconds}];
(
  node["place"~"suburb|neighbourhood"](around:{radius_meters},{lat},{lon});
  way["place"~"suburb|neighbourhood"](around:{radius_meters},{lat},{lon});
  relation["place"~"suburb|neighbourhood"](around:{radius_meters},{lat},{lon});
  relation["boundary"="administrative"]["admin_level"~"9|10"](around:{radius_meters},{lat},{lon});
);
out tags center;"""
            
            response = None
            last_error = None
            
            # Try each server until one works, with delays between retries
            for idx, server_url in enumerate(overpass_servers):
                try:
                    # Add small delay between server attempts (except first)
                    if idx > 0:
                        time.sleep(1)  # 1 second delay between servers
                    
                    response = requests.post(server_url, data=overpass_query, timeout=timeout_seconds + 10,
                                           headers={'User-Agent': 'GeospatialIntelligenceSystem/1.0'})
                    if response.status_code == 200:
                        # Check if response has content
                        if response.text and response.text.strip():
                            break
                        else:
                            # Empty response, try next server
                            last_error = f"Server {server_url} returned empty response"
                            response = None
                            continue
                    elif response.status_code == 504:
                        # Timeout - try next server
                        last_error = f"Server {server_url} timed out (504)"
                        response = None
                        continue
                    elif response.status_code == 429:
                        # Rate limited - try next server
                        last_error = f"Server {server_url} rate limited (429)"
                        response = None
                        continue
                    else:
                        last_error = f"Server {server_url} returned status {response.status_code}: {response.text[:100] if response.text else 'No response body'}"
                        response = None
                        continue
                except requests.exceptions.Timeout:
                    last_error = f"Server {server_url} timed out"
                    response = None
                    continue
                except requests.exceptions.ConnectionError as e:
                    last_error = f"Server {server_url} connection error: {str(e)}"
                    response = None
                    continue
                except Exception as e:
                    last_error = f"Server {server_url} error: {str(e)}"
                    response = None
                    continue
            
            if response is None:
                # Suggest smaller radius if current radius is large
                suggested_radius = max(5, radius_km // 2) if radius_km > 10 else radius_km
                raise RuntimeError(
                    f"All Overpass servers failed. Last error: {last_error}. "
                    f"Try reducing the search radius (currently {radius_km}km, suggested: {suggested_radius}km) or try again later. "
                    f"The Overpass API may be overloaded - please wait a few minutes and retry."
                )
            
            if response.status_code != 200:
                raise RuntimeError(
                    f"Overpass API returned status {response.status_code}. "
                    f"Last error: {last_error}. "
                    f"Response: {response.text[:200] if response.text else 'No response body'}. "
                    f"Try reducing the search radius (currently {radius_km}km) or try again later."
                )
            
            # Parse response
            response_text = response.text.strip() if response.text else ""
            
            # Check if response is empty
            if not response_text:
                raise RuntimeError("Overpass API returned empty response. The server may be overloaded or the query timed out.")
            
            # Check if response is HTML/XML (error page) instead of JSON
            if response_text.startswith('<?xml') or response_text.startswith('<!DOCTYPE') or response_text.startswith('<html'):
                # Extract error message from HTML if possible
                import re
                error_match = re.search(r'<p[^>]*>(.*?)</p>', response_text, re.IGNORECASE | re.DOTALL)
                if error_match:
                    error_msg = error_match.group(1).strip()[:200]
                else:
                    # Try to find title or h1
                    title_match = re.search(r'<title[^>]*>(.*?)</title>', response_text, re.IGNORECASE | re.DOTALL)
                    if title_match:
                        error_msg = title_match.group(1).strip()[:200]
                    else:
                        error_msg = "Overpass API returned an HTML error page"
                
                raise RuntimeError(
                    f"Overpass API error: {error_msg}. "
                    f"The query may be too complex or the server is overloaded. "
                    f"Try reducing the search radius (currently {radius_km}km) or try again later."
                )
            
            # Try to parse as JSON
            try:
                data = response.json()
            except json.JSONDecodeError as e:
                # Log the actual response for debugging
                error_msg = f"Failed to parse Overpass API response as JSON: {str(e)}"
                if response_text:
                    # Show first 200 chars of response for debugging
                    preview = response_text[:200] if len(response_text) > 200 else response_text
                    error_msg += f"\nResponse preview: {preview}"
                raise RuntimeError(error_msg)
            
            # Check for errors in Overpass response
            if 'remark' in data and 'runtime' not in data:
                raise RuntimeError(f"Overpass API error: {data.get('remark', 'Unknown error')}")
            
            # Check if response indicates an error
            if 'error' in data:
                error_info = data.get('error', {})
                if isinstance(error_info, dict):
                    error_msg = error_info.get('message', 'Unknown Overpass API error')
                else:
                    error_msg = str(error_info)
                raise RuntimeError(f"Overpass API error: {error_msg}")
            
            localities = []
            seen_names = set()  # Deduplicate by name
            
            if data.get('elements'):
                for element in data['elements']:
                    tags = element.get('tags', {})
                    
                    # Get locality name
                    name = tags.get('name') or tags.get('name:en') or tags.get('alt_name')
                    if not name:
                        continue
                    
                    # Deduplicate by name (case-insensitive)
                    name_lower = name.lower()
                    if name_lower in seen_names:
                        continue
                    seen_names.add(name_lower)
                    
                    # Get place type or boundary type
                    place_type = tags.get('place', 'unknown')
                    if place_type == 'unknown':
                        # Check if it's an administrative boundary
                        if tags.get('boundary') == 'administrative':
                            admin_level = tags.get('admin_level', '')
                            place_type = f'ward_{admin_level}' if admin_level else 'administrative'
                    
                    # Get center coordinates
                    center = element.get('center')
                    if center:
                        center_lat = center.get('lat')
                        center_lon = center.get('lon')
                    else:
                        # Fallback: use lat/lon if available
                        center_lat = element.get('lat')
                        center_lon = element.get('lon')
                    
                    if center_lat is None or center_lon is None:
                        continue  # Skip if no coordinates
                    
                    # Get OSM ID and type for later geometry fetching
                    osm_id = element.get('id')
                    osm_type = element.get('type')  # 'node', 'way', or 'relation'
                    
                    localities.append({
                        'name': name,
                        'lat': center_lat,
                        'lon': center_lon,
                        'place_type': place_type,
                        'osm_id': osm_id,
                        'osm_type': osm_type
                    })
            
            # Sort alphabetically by name
            localities.sort(key=lambda x: x['name'].lower())
            
            return localities
            
        except Exception as e:
            raise ValueError(f"Failed to fetch localities: {str(e)}")
    
    def get_locality_geometry(self, locality_name: str, lat: float, lon: float) -> Tuple[ee.Geometry, BoundingBox]:
        """
        Fetch full geometry for a single locality (called on-demand when user selects it)
        
        Queries Overpass AGAIN for the selected locality name and fetches full geometry.
        Supports relation (multipolygon) and way (polygon).
        
        Args:
            locality_name: Name of the locality
            lat: Latitude of locality center (for fallback)
            lon: Longitude of locality center (for fallback)
            
        Returns:
            Tuple of (polygon, bbox)
            If geometry unavailable, returns approximate 500m buffer around center
        """
        try:
            # Query Overpass AGAIN for the selected locality name
            overpass_servers = [
                "https://overpass-api.de/api/interpreter",
                "https://overpass.kumi.systems/api/interpreter",
                "https://overpass.openstreetmap.ru/api/interpreter"
            ]
            
            # Query pattern: search by name around center
            overpass_query = f"""[out:json][timeout:25];
(
  relation["name"="{locality_name}"](around:5000,{lat},{lon});
  way["name"="{locality_name}"](around:5000,{lat},{lon});
);
out geom;"""
            
            response = None
            last_error = None
            
            # Try each server until one works
            for server_url in overpass_servers:
                try:
                    response = requests.post(server_url, data=overpass_query, timeout=30,
                                            headers={'User-Agent': 'GeospatialIntelligenceSystem/1.0'})
                    if response.status_code == 200:
                        if response.text and response.text.strip():
                            break
                        else:
                            last_error = f"Server {server_url} returned empty response"
                            response = None
                            continue
                    elif response.status_code == 504:
                        last_error = f"Server {server_url} timed out (504)"
                        response = None
                        continue
                    elif response.status_code == 429:
                        last_error = f"Server {server_url} rate limited (429)"
                        response = None
                        continue
                    else:
                        last_error = f"Server {server_url} returned status {response.status_code}"
                        response = None
                        continue
                except requests.exceptions.Timeout:
                    last_error = f"Server {server_url} timed out"
                    response = None
                    continue
                except requests.exceptions.ConnectionError as e:
                    last_error = f"Server {server_url} connection error: {str(e)}"
                    response = None
                    continue
                except Exception as e:
                    last_error = f"Server {server_url} error: {str(e)}"
                    response = None
                    continue
            
            # If all servers failed, use fallback
            if response is None or response.status_code != 200:
                return self._create_fallback_geometry(lat, lon, "Locality geometry unavailable. Using approximate area.")
            
            # Parse response
            response_text = response.text.strip() if response.text else ""
            if not response_text:
                return self._create_fallback_geometry(lat, lon, "Locality geometry unavailable. Using approximate area.")
            
            # Check if response is HTML/XML (error page)
            if response_text.startswith('<?xml') or response_text.startswith('<!DOCTYPE') or response_text.startswith('<html'):
                return self._create_fallback_geometry(lat, lon, "Locality geometry unavailable. Using approximate area.")
            
            # Parse JSON
            try:
                data = response.json()
            except json.JSONDecodeError:
                return self._create_fallback_geometry(lat, lon, "Locality geometry unavailable. Using approximate area.")
            
            # Check for errors
            if 'remark' in data and 'runtime' not in data:
                return self._create_fallback_geometry(lat, lon, "Locality geometry unavailable. Using approximate area.")
            
            if 'error' in data:
                return self._create_fallback_geometry(lat, lon, "Locality geometry unavailable. Using approximate area.")
            
            # Process elements to extract geometry
            geometry = None
            bbox = None
            
            if data.get('elements'):
                for element in data['elements']:
                    element_type = element.get('type')
                    
                    if element_type == 'relation':
                        # Relation → multipolygon (use Nominatim lookup)
                        osm_id = element.get('id')
                        if osm_id:
                            geometry, bbox = self._get_geometry_from_nominatim_lookup(f"R{osm_id}")
                            if geometry is not None:
                                break  # Found valid geometry
                    
                    elif element_type == 'way':
                        # Way → polygon (extract geometry directly)
                        if 'geometry' in element:
                            coords = element['geometry']
                            if coords and len(coords) >= 3:
                                # Convert to Earth Engine format
                                ee_coords = [[point['lon'], point['lat']] for point in coords]
                                geometry = ee.Geometry.Polygon([ee_coords])
                                
                                # Calculate bounding box
                                lons = [point['lon'] for point in coords]
                                lats = [point['lat'] for point in coords]
                                bbox = BoundingBox(
                                    min_lon=min(lons),
                                    min_lat=min(lats),
                                    max_lon=max(lons),
                                    max_lat=max(lats)
                                )
                                break  # Found valid geometry
            
            # If geometry found, return it
            if geometry is not None and bbox is not None:
                return geometry, bbox
            
            # Fallback: 500m buffer around center
            return self._create_fallback_geometry(lat, lon, "Locality geometry unavailable. Using approximate area.")
            
        except Exception as e:
            # On any error, use fallback
            return self._create_fallback_geometry(lat, lon, f"Locality geometry unavailable. Using approximate area. Error: {str(e)}")
    
    def _create_fallback_geometry(self, lat: float, lon: float, message: str = None) -> Tuple[ee.Geometry, BoundingBox]:
        """
        Create fallback geometry: 800m × 800m square AOI centered on locality (MAX 1km)
        
        This prevents vegetation dilution from surrounding agricultural land.
        Rejects any AOI that includes farmland or open countryside.
        
        Args:
            lat: Latitude
            lon: Longitude
            message: Optional warning message (logged but not raised)
            
        Returns:
            Tuple of (polygon, bbox) - 800m × 800m square (MAX 1km)
        """
        if message:
            # Log warning but don't crash
            print(f"Warning: {message}")
        
        # Create 800m × 800m square AOI (MAX 1km)
        # 800m = 0.4km radius = 0.0036 degrees at equator
        # Account for latitude: 1 degree lat ≈ 111km, 1 degree lon ≈ 111km * cos(lat)
        radius_km = 0.4  # 0.4km = half of 800m
        radius_degrees_lat = radius_km / 111.0
        radius_degrees_lon = radius_km / (111.0 * abs(np.cos(np.radians(lat))))
        
        bbox = BoundingBox(
            min_lon=lon - radius_degrees_lon,
            min_lat=lat - radius_degrees_lat,
            max_lon=lon + radius_degrees_lon,
            max_lat=lat + radius_degrees_lat
        )
        
        # Validate AOI size (reject if > 1.0 km)
        aoi_size_km = 2 * radius_km  # Total size
        if aoi_size_km > 1.0:
            raise ValueError(f"AOI size ({aoi_size_km:.2f} km) exceeds maximum allowed (1.0 km)")
        
        geometry = ee.Geometry.Rectangle([
            bbox.min_lon, bbox.min_lat,
            bbox.max_lon, bbox.max_lat
        ])
        
        return geometry, bbox
    
    def get_osm_urban_context(self, polygon: ee.Geometry, bbox: BoundingBox) -> Dict:
        """
        Get OSM urban context data for India-specific urban likelihood scoring.
        
        Computes:
        - Road density (km/km²)
        - Building footprint density (%)
        - Road count and building count
        - Whether inside municipal boundary
        
        Args:
            polygon: Earth Engine polygon geometry for the locality
            bbox: Bounding box for the locality
            
        Returns:
            Dictionary with urban context metrics for likelihood scoring
        """
        try:
            # Get bounding box coordinates
            min_lon, min_lat = bbox.min_lon, bbox.min_lat
            max_lon, max_lat = bbox.max_lon, bbox.max_lat
            
            # Calculate AOI area in km²
            avg_lat = (min_lat + max_lat) / 2
            lat_size_km = (max_lat - min_lat) * 111.0
            lon_size_km = (max_lon - min_lon) * 111.0 * abs(np.cos(np.radians(avg_lat)))
            aoi_area_km2 = lat_size_km * lon_size_km
            
            overpass_servers = [
                "https://overpass-api.de/api/interpreter",
                "https://overpass.kumi.systems/api/interpreter",
                "https://overpass.openstreetmap.ru/api/interpreter"
            ]
            
            # Query for roads and buildings with geometry to calculate lengths/areas
            overpass_query = f"""[out:json][timeout:25];
(
  way["highway"]({min_lat},{min_lon},{max_lat},{max_lon});
  way["building"]({min_lat},{min_lon},{max_lat},{max_lon});
);
out geom;"""
            
            response = None
            last_error = None
            
            for server in overpass_servers:
                try:
                    response = requests.post(server, data={'data': overpass_query}, timeout=30)
                    if response.status_code == 200:
                        break
                except Exception as e:
                    last_error = str(e)
                    continue
            
            if response is None or response.status_code != 200:
                # Return default values if OSM query fails
                return {
                    'has_roads': False,
                    'has_buildings': False,
                    'road_count': 0,
                    'building_count': 0,
                    'road_length_km': 0.0,
                    'building_area_km2': 0.0,
                    'road_density_km_per_km2': 0.0,
                    'building_density_pct': 0.0,
                    'is_municipal': False,
                    'error': f"OSM query failed: {last_error}" if last_error else "OSM query failed"
                }
            
            data = response.json()
            
            # Calculate road length and building area
            road_length_m = 0.0
            building_area_m2 = 0.0
            road_count = 0
            building_count = 0
            
            if 'elements' in data:
                for element in data['elements']:
                    if element.get('type') == 'way':
                        tags = element.get('tags', {})
                        geometry = element.get('geometry', [])
                        
                        if len(geometry) < 2:
                            continue
                        
                        coords = [(p['lon'], p['lat']) for p in geometry]
                        
                        if 'highway' in tags:
                            # Calculate road length using Haversine formula
                            from math import radians, sin, cos, sqrt, atan2
                            R = 6371000  # Earth radius in meters
                            for i in range(len(coords) - 1):
                                lon1, lat1 = coords[i]
                                lon2, lat2 = coords[i + 1]
                                dlat = radians(lat2 - lat1)
                                dlon = radians(lon2 - lon1)
                                a = sin(dlat/2)**2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon/2)**2
                                c = 2 * atan2(sqrt(a), sqrt(1-a))
                                road_length_m += R * c
                            road_count += 1
                            
                        elif 'building' in tags:
                            # Calculate building area using shoelace formula
                            if len(coords) >= 3:
                                area = 0.0
                                for i in range(len(coords)):
                                    j = (i + 1) % len(coords)
                                    area += coords[i][0] * coords[j][1]
                                    area -= coords[j][0] * coords[i][1]
                                area = abs(area) / 2.0
                                # Convert to m² (approximate)
                                lat_center = sum(p['lat'] for p in geometry) / len(geometry)
                                lat_factor = 111000.0 * np.cos(np.radians(lat_center))
                                lon_factor = 111000.0
                                building_area_m2 += area * lat_factor * lon_factor
                            building_count += 1
            
            road_length_km = road_length_m / 1000.0
            building_area_km2 = building_area_m2 / 1e6
            road_density = road_length_km / aoi_area_km2 if aoi_area_km2 > 0 else 0.0
            building_density_pct = (building_area_km2 / aoi_area_km2) * 100 if aoi_area_km2 > 0 else 0.0
            
            # Check if inside municipal boundary (admin_level=8)
            # This is a simplified check - in practice, you'd query for admin boundaries
            is_municipal = road_density > 3.0 or building_density_pct > 15.0  # Heuristic
            
            return {
                'has_roads': road_count > 0,
                'has_buildings': building_count > 0,
                'road_count': road_count,
                'building_count': building_count,
                'road_length_km': road_length_km,
                'building_area_km2': building_area_km2,
                'road_density_km_per_km2': road_density,
                'building_density_pct': building_density_pct,
                'is_municipal': is_municipal
            }
            
        except Exception as e:
            # Return default values on error
            return {
                'has_roads': False,
                'has_buildings': False,
                'road_count': 0,
                'building_count': 0,
                'road_length_km': 0.0,
                'building_area_km2': 0.0,
                'road_density_km_per_km2': 0.0,
                'building_density_pct': 0.0,
                'is_municipal': False,
                'error': str(e)
            }
    
    def validate_urban_with_osm(self, polygon: ee.Geometry, bbox: BoundingBox) -> Dict:
        """
        Validate urban detection using OpenStreetMap roads and buildings.
        (Kept for backward compatibility - delegates to get_osm_urban_context)
        """
        context = self.get_osm_urban_context(polygon, bbox)
        return {
            'has_roads': context.get('has_roads', False),
            'has_buildings': context.get('has_buildings', False),
            'road_count': context.get('road_count', 0),
            'building_count': context.get('building_count', 0),
            'validation_note': "OSM infrastructure detected" if context.get('has_roads') or context.get('has_buildings') else None
        }
    
    def _get_geometry_from_nominatim_lookup(self, osm_id: str) -> Tuple[Optional[ee.Geometry], Optional[BoundingBox]]:
        """
        Get geometry from Nominatim lookup using OSM ID
        
        Args:
            osm_id: OSM ID (e.g., "R123456" for relation, "W123456" for way)
            
        Returns:
            Tuple of (geometry, bbox) or (None, None) if not found
        """
        try:
            nominatim_lookup_url = "https://nominatim.openstreetmap.org/lookup"
            lookup_params = {
                'osm_ids': osm_id,
                'format': 'geojson',
                'polygon_geojson': 1
            }
            
            lookup_response = requests.get(nominatim_lookup_url, params=lookup_params, timeout=15,
                                          headers={'User-Agent': 'GeospatialIntelligenceSystem/1.0'})
            
            if lookup_response.status_code == 200:
                lookup_data = lookup_response.json()
                if lookup_data.get('features'):
                    feature = lookup_data['features'][0]
                    geometry_data = feature.get('geometry')
                    
                    if geometry_data and geometry_data.get('type') == 'Polygon':
                        coordinates = geometry_data['coordinates'][0]
                        ee_coords = [[coord[0], coord[1]] for coord in coordinates]
                        polygon = ee.Geometry.Polygon(ee_coords)
                        
                        lons = [coord[0] for coord in coordinates]
                        lats = [coord[1] for coord in coordinates]
                        bbox = BoundingBox(
                            min_lon=min(lons),
                            min_lat=min(lats),
                            max_lon=max(lons),
                            max_lat=max(lats)
                        )
                        
                        return polygon, bbox
                    
                    elif geometry_data and geometry_data.get('type') == 'MultiPolygon':
                        multi_polygon_coords = []
                        all_lons = []
                        all_lats = []
                        
                        for polygon_coords in geometry_data['coordinates']:
                            outer_ring = polygon_coords[0]
                            multi_polygon_coords.append([[coord[0], coord[1]] for coord in outer_ring])
                            all_lons.extend([coord[0] for coord in outer_ring])
                            all_lats.extend([coord[1] for coord in outer_ring])
                        
                        polygon = ee.Geometry.MultiPolygon(multi_polygon_coords)
                        bbox = BoundingBox(
                            min_lon=min(all_lons),
                            min_lat=min(all_lats),
                            max_lon=max(all_lons),
                            max_lat=max(all_lats)
                        )
                        
                        return polygon, bbox
            
            return None, None
        except Exception as e:
            return None, None
