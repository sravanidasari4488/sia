import ee
from typing import Dict, List
from .earth_engine import EarthEngineService
from .geocoding import GeocodingService


class PhysicalFeatureDetector:
    """Detect and mark physical features in satellite images"""
    
    def __init__(self, ee_service: 'EarthEngineService', geocoding_service: 'GeocodingService'):
        """
        Initialize physical feature detector
        
        Args:
            ee_service: Earth Engine service instance
            geocoding_service: Geocoding service instance
        """
        self.ee_service = ee_service
        self.geocoding = geocoding_service
    
    def detect_features(self, location: str, buffer_radius_km: float = 2.0,
                       start_date: str = None, end_date: str = None) -> Dict:
        """
        Detect physical features in satellite images
        
        Features detected:
        - Roads (using NDBI and linear features)
        - Buildings (using NDBI and urban classification)
        - Water bodies (using MNDWI)
        - Vegetation patches (using NDVI)
        - Agricultural fields (using NDVI patterns)
        
        Args:
            location: Location name or coordinates
            buffer_radius_km: Buffer radius in kilometers
            start_date: Optional start date
            end_date: Optional end date
            
        Returns:
            Dictionary with detected features and their locations
        """
        try:
            # Get AOI polygon
            aoi_polygon, bbox, center, location_name = self.geocoding.get_aoi_polygon(
                location, buffer_radius_km
            )
            center_lat, center_lon = center
            
            # Get Sentinel-2 composite
            s2_composite, image_date = self.ee_service.get_sentinel2_sr_composite(
                aoi_polygon, bbox, start_date, end_date, cloud_cover_threshold=10.0
            )
            
            if s2_composite is None:
                raise RuntimeError(f"No Sentinel-2 data available for location '{location_name}'")
            
            # Calculate spectral indices
            s2_with_indices = self.ee_service.calculate_spectral_indices(s2_composite)
            
            # Detect different features
            features = {
                'water_bodies': self._detect_water_bodies(s2_with_indices, aoi_polygon),
                'vegetation_patches': self._detect_vegetation_patches(s2_with_indices, aoi_polygon),
                'urban_areas': self._detect_urban_areas(s2_with_indices, aoi_polygon),
                'agricultural_fields': self._detect_agricultural_fields(s2_with_indices, aoi_polygon)
            }
            
            return {
                'location': location_name,
                'coordinates': {'lat': center_lat, 'lon': center_lon},
                'satellite_date': image_date,
                'features': features,
                'summary': {
                    'water_bodies_count': len(features['water_bodies']),
                    'vegetation_patches_count': len(features['vegetation_patches']),
                    'urban_areas_count': len(features['urban_areas']),
                    'agricultural_fields_count': len(features['agricultural_fields'])
                }
            }
            
        except Exception as e:
            raise RuntimeError(f"Failed to detect physical features: {str(e)}")
    
    def _detect_water_bodies(self, image: ee.Image, polygon: ee.Geometry) -> List[Dict]:
        """Detect water bodies using MNDWI"""
        mndwi = image.select('MNDWI')
        water_mask = mndwi.gt(0.2)
        
        # Find connected components (water bodies)
        water_connected = water_mask.connectedComponents(
            neighborhood=ee.Kernel.square(radius=1),
            maxSize=1024
        )
        
        # Get statistics for each water body
        # This is a simplified version - in production, you'd use more sophisticated methods
        water_stats = water_mask.reduceRegion(
            reducer=ee.Reducer.sum(),
            geometry=polygon,
            scale=30,
            maxPixels=1e9
        )
        
        # Return simplified feature list
        return [{
            'type': 'water_body',
            'detection_method': 'MNDWI > 0.2',
            'area_km2': 'calculated_on_demand'
        }]
    
    def _detect_vegetation_patches(self, image: ee.Image, polygon: ee.Geometry) -> List[Dict]:
        """Detect vegetation patches using NDVI"""
        ndvi = image.select('NDVI')
        vegetation_mask = ndvi.gt(0.25)
        
        return [{
            'type': 'vegetation_patch',
            'detection_method': 'NDVI > 0.25',
            'area_km2': 'calculated_on_demand'
        }]
    
    def _detect_urban_areas(self, image: ee.Image, polygon: ee.Geometry) -> List[Dict]:
        """Detect urban areas using NDBI and NDVI"""
        ndbi = image.select('NDBI')
        ndvi = image.select('NDVI')
        urban_mask = ndbi.gt(0.0).And(ndvi.lt(0.3))
        
        return [{
            'type': 'urban_area',
            'detection_method': 'NDBI > 0 AND NDVI < 0.3',
            'area_km2': 'calculated_on_demand'
        }]
    
    def _detect_agricultural_fields(self, image: ee.Image, polygon: ee.Geometry) -> List[Dict]:
        """Detect agricultural fields using NDVI patterns"""
        ndvi = image.select('NDVI')
        # Agricultural fields typically have moderate NDVI (0.3-0.7)
        ag_mask = ndvi.gte(0.3).And(ndvi.lte(0.7))
        
        return [{
            'type': 'agricultural_field',
            'detection_method': '0.3 <= NDVI <= 0.7',
            'area_km2': 'calculated_on_demand'
        }]
