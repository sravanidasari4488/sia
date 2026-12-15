import ee
from typing import Dict, Optional
from datetime import datetime

# Supabase client (optional - only if credentials are provided)
try:
    from supabase import create_client, Client
    SUPABASE_AVAILABLE = True
except ImportError:
    SUPABASE_AVAILABLE = False


class SupabaseService:
    """Handle Supabase database operations for caching"""
    
    def __init__(self, supabase_url: Optional[str] = None, supabase_key: Optional[str] = None):
        """
        Initialize Supabase client
        
        Args:
            supabase_url: Supabase project URL
            supabase_key: Supabase service role key (for server-side operations)
        """
        self.client: Optional[Client] = None
        if SUPABASE_AVAILABLE and supabase_url and supabase_key:
            try:
                self.client = create_client(supabase_url, supabase_key)
            except Exception as e:
                # Supabase not available, continue without caching
                self.client = None
    
    def is_available(self) -> bool:
        """Check if Supabase is configured and available"""
        return self.client is not None
    
    def insert_locality(self, city: str, name: str, geometry: ee.Geometry, lat: float, lon: float) -> Optional[str]:
        """
        Insert locality into Supabase database
        
        Args:
            city: City name
            name: Locality name
            geometry: Earth Engine geometry (will be converted to GeoJSON)
            lat: Latitude
            lon: Longitude
            
        Returns:
            Locality ID (UUID) if successful, None otherwise
        """
        if not self.client:
            return None
        
        try:
            # Convert Earth Engine geometry to GeoJSON
            geojson = self._ee_geometry_to_geojson(geometry)
            
            if not geojson:
                return None
            
            # Insert into localities table
            result = self.client.table('localities').insert({
                'city': city,
                'name': name,
                'geometry': geojson,  # Supabase will use ST_GeomFromGeoJSON()
                'lat': lat,
                'lon': lon
            }).execute()
            
            if result.data and len(result.data) > 0:
                return result.data[0]['id']
            
            return None
            
        except Exception as e:
            # Fail silently - caching is optional
            return None
    
    def get_locality_id(self, city: str, name: str) -> Optional[str]:
        """
        Get locality ID from database
        
        Args:
            city: City name
            name: Locality name
            
        Returns:
            Locality ID if found, None otherwise
        """
        if not self.client:
            return None
        
        try:
            result = self.client.table('localities').select('id').eq('city', city).eq('name', name).execute()
            
            if result.data and len(result.data) > 0:
                return result.data[0]['id']
            
            return None
            
        except Exception:
            return None
    
    def get_cached_landcover(self, locality_id: str) -> Optional[Dict]:
        """
        Get cached landcover data if it exists and is fresh (< 30 days)
        
        Args:
            locality_id: UUID of the locality
            
        Returns:
            Cached histogram data if fresh, None otherwise
        """
        if not self.client:
            return None
        
        try:
            result = self.client.table('landcover_cache').select('*').eq('locality_id', locality_id).execute()
            
            if result.data and len(result.data) > 0:
                cache_entry = result.data[0]
                last_updated = datetime.fromisoformat(cache_entry['last_updated'].replace('Z', '+00:00'))
                
                # Check if cache is fresh (within 30 days)
                age = datetime.now(last_updated.tzinfo) - last_updated
                if age.days < 30:
                    return {
                        'dw_histogram': cache_entry['dw_histogram'],
                        'satellite_source': cache_entry.get('satellite_source', 'Dynamic World'),
                        'satellite_date': cache_entry.get('satellite_date')
                    }
            
            return None
            
        except Exception:
            return None
    
    def save_landcover_cache(self, locality_id: str, dw_histogram: Dict, 
                            satellite_source: str = 'Dynamic World', 
                            satellite_date: Optional[str] = None):
        """
        Save landcover histogram to cache
        
        Args:
            locality_id: UUID of the locality
            dw_histogram: Pixel histogram dictionary
            satellite_source: Source of satellite data
            satellite_date: Date of satellite image
        """
        if not self.client:
            return
        
        try:
            # Upsert (insert or update) cache entry
            self.client.table('landcover_cache').upsert({
                'locality_id': locality_id,
                'dw_histogram': dw_histogram,
                'satellite_source': satellite_source,
                'satellite_date': satellite_date,
                'last_updated': datetime.now().isoformat()
            }).execute()
            
        except Exception:
            # Fail silently - caching is optional
            pass
    
    def _ee_geometry_to_geojson(self, geometry: ee.Geometry) -> Optional[Dict]:
        """
        Convert Earth Engine geometry to GeoJSON format
        
        Args:
            geometry: Earth Engine geometry
            
        Returns:
            GeoJSON dictionary or None if conversion fails
        """
        try:
            # Get geometry info from Earth Engine
            geom_info = geometry.getInfo()
            
            if geom_info.get('type') == 'Polygon':
                return {
                    'type': 'Polygon',
                    'coordinates': geom_info.get('coordinates', [])
                }
            elif geom_info.get('type') == 'MultiPolygon':
                return {
                    'type': 'MultiPolygon',
                    'coordinates': geom_info.get('coordinates', [])
                }
            
            return None
            
        except Exception:
            return None
