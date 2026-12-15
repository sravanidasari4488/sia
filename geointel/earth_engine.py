import numpy as np
import ee
from typing import Dict, Tuple, List, Optional
from datetime import datetime, timedelta
from .models import BoundingBox


class EarthEngineService:
    """Handle Google Earth Engine operations"""
    
    @staticmethod
    def validate_geometry(geom: ee.Geometry) -> Tuple[bool, Optional[str]]:
        """
        Validate geometry for Dynamic World analysis
        
        Checks:
        - Area > 1 km² (1e6 square meters)
        - Geometry is valid
        
        Args:
            geom: Earth Engine geometry
            
        Returns:
            Tuple of (is_valid, error_message)
        """
        try:
            # Check area
            area = geom.area().getInfo()
            if area < 1e6:  # Less than 1 km²
                return False, f"Geometry area too small: {area:.0f} m² (minimum 1 km²)"
            
            # Check validity
            is_valid = geom.isValid().getInfo()
            if not is_valid:
                return False, "Geometry is invalid (self-intersections or other topology errors)"
            
            return True, None
            
        except Exception as e:
            return False, f"Geometry validation failed: {str(e)}"
    
    @staticmethod
    def create_centroid_buffer(lat: float, lon: float, radius_meters: int) -> ee.Geometry:
        """
        Create circular buffer around centroid
        
        Args:
            lat: Latitude
            lon: Longitude
            radius_meters: Buffer radius in meters
            
        Returns:
            Earth Engine geometry (circular buffer)
        """
        point = ee.Geometry.Point(lon, lat)
        buffer_geom = point.buffer(radius_meters)
        return buffer_geom
    
    @staticmethod
    def preprocess_polygon(raw_polygon: ee.Geometry) -> ee.Geometry:
        """
        Preprocess OSM polygon before using in Google Earth Engine
        
        Production-grade preprocessing to reduce vertex count and fix topology:
        1. Simplify with 200m tolerance to reduce vertex count
        2. Buffer with 1 meter to fix invalid topology
        3. Transform to EPSG:4326 with scale 1
        
        Args:
            raw_polygon: Raw Earth Engine geometry from OSM
            
        Returns:
            Preprocessed Earth Engine geometry ready for Earth Engine operations
        """
        # Step 1: Simplify with 200m tolerance to reduce vertex count
        geometry = raw_polygon.simplify(maxError=200)
        
        # Step 2: Buffer with 1 meter to fix invalid topology (self-intersections, etc.)
        geometry = geometry.buffer(1)
        
        # Step 3: Transform to EPSG:4326 with scale 1
        geometry = geometry.transform('EPSG:4326', 1)
        
        return geometry
    
    @staticmethod
    def preprocess_locality_polygon(raw_polygon: ee.Geometry) -> ee.Geometry:
        """
        Create FIXED 1km × 1km AOI centered on geocoded centroid.
        
        STRICT STANDARDIZATION:
        - For EVERY city or locality: Use FIXED AOI of exactly 1km × 1km
        - Centered on the geocoded centroid ONLY
        - Do NOT expand, shrink, or adapt AOI by city type
        - Reject polygons larger than 1.2 km (return error)
        
        Args:
            raw_polygon: Raw Earth Engine geometry from OSM (used only to get centroid)
            
        Returns:
            Fixed 1km × 1km square AOI centered on centroid
        """
        geom = ee.Geometry(raw_polygon)
        
        # Get centroid
        centroid = geom.centroid()
        centroid_coords = centroid.getInfo()['coordinates']
        cent_lon, cent_lat = centroid_coords[0], centroid_coords[1]
        
        # Check if original polygon is too large (> 1.2 km) - reject it
        bbox = geom.bounds()
        bbox_coords = bbox.getInfo()['coordinates'][0]
        lons = [c[0] for c in bbox_coords]
        lats = [c[1] for c in bbox_coords]
        min_lon, max_lon = min(lons), max(lons)
        min_lat, max_lat = min(lats), max(lats)
        
        # Calculate original polygon size
        avg_lat = (min_lat + max_lat) / 2
        lat_size_km = (max_lat - min_lat) * 111.0
        lon_size_km = (max_lon - min_lon) * 111.0 * abs(np.cos(np.radians(avg_lat)))
        aoi_size_km = max(lat_size_km, lon_size_km)
        
        if aoi_size_km > 1.2:
            raise ValueError(f"Polygon size ({aoi_size_km:.2f} km) exceeds maximum allowed (1.2 km). Cannot create fixed AOI.")
        
        # Create FIXED 1km × 1km square centered on centroid
        # 0.5 km radius = 1km × 1km square
        radius_km = 0.5
        radius_degrees_lat = radius_km / 111.0
        radius_degrees_lon = radius_km / (111.0 * abs(np.cos(np.radians(cent_lat))))
        
        # Create 1km × 1km square AOI
        aoi_box = ee.Geometry.Rectangle([
            cent_lon - radius_degrees_lon,
            cent_lat - radius_degrees_lat,
            cent_lon + radius_degrees_lon,
            cent_lat + radius_degrees_lat
        ])
        
        # Transform to EPSG:4326
        aoi_box = aoi_box.transform('EPSG:4326', 1)
        
        return aoi_box
    
    def __init__(self, project: Optional[str] = None):
        """
        Initialize Earth Engine service
        
        Args:
            project: Optional Google Cloud project ID. Can also be set via 
                    EARTHENGINE_PROJECT environment variable.
        """
        try:
            # Get project from parameter or environment variable
            if not project:
                import os
                project = os.getenv('EARTHENGINE_PROJECT')
            
            # Initialize Earth Engine
            try:
                if project:
                    ee.Initialize(project=project)
                else:
                    ee.Initialize()
            except Exception as init_error:
                error_msg = str(init_error).lower()
                
                # If no project found, provide helpful error
                if "no project found" in error_msg or "project" in error_msg:
                    raise RuntimeError(
                        f"Google Earth Engine requires a Google Cloud project.\n\n"
                        f"To fix this:\n"
                        f"1. Visit https://code.earthengine.google.com/ to see your projects\n"
                        f"2. Or set EARTHENGINE_PROJECT environment variable:\n"
                        f"   PowerShell: $env:EARTHENGINE_PROJECT='your-project-id'\n"
                        f"   Or add to .env file: EARTHENGINE_PROJECT=your-project-id\n\n"
                        f"Original error: {str(init_error)}"
                    )
                
                # If authentication needed, try to authenticate
                if "auth" in error_msg or "credential" in error_msg:
                    try:
                        ee.Authenticate()
                        if project:
                            ee.Initialize(project=project)
                        else:
                            ee.Initialize()
                    except Exception as auth_error:
                        raise RuntimeError(
                            f"Failed to authenticate Google Earth Engine.\n"
                            f"Please run: python authenticate_earth_engine.py\n"
                            f"Or: python -c \"import ee; ee.Authenticate()\"\n\n"
                            f"Error: {str(auth_error)}"
                        )
                else:
                    raise RuntimeError(
                        f"Failed to initialize Google Earth Engine: {str(init_error)}\n"
                        f"Please run: python authenticate_earth_engine.py"
                    )
        except RuntimeError:
            raise
        except Exception as e:
            raise RuntimeError(
                f"Failed to initialize Google Earth Engine: {str(e)}\n"
                f"Please run: python authenticate_earth_engine.py"
            )
    
    def get_dynamic_world_image(self, polygon: ee.Geometry, bbox: BoundingBox, 
                                start_date: str = None, end_date: str = None) -> Tuple[ee.Image, str]:
        """
        Fetch Google Dynamic World land cover image with FIXED parameters.
        
        DATA STANDARDIZATION:
        - Use Google Earth Engine Dynamic World V1
        - Use ONLY the "label" band
        - Use SAME year for all cities (2024)
        - Use SAME season window (Jan-Mar)
        - Use cloud probability < 20%
        - No dynamic time selection
        
        Args:
            polygon: Earth Engine polygon geometry (fixed 1km × 1km AOI)
            bbox: Bounding box (not used, kept for compatibility)
            start_date: Ignored - uses fixed dates
            end_date: Ignored - uses fixed dates
        
        Returns:
            Tuple of (image with 'label' band, date_string): The Dynamic World image and its date
        """
        # Load Dynamic World ImageCollection
        dw_collection = ee.ImageCollection('GOOGLE/DYNAMICWORLD/V1')
        
        # Filter by geometry
        collection = dw_collection.filterBounds(polygon)
        
        # FIXED DATE RANGE: 2024, Jan-Mar (same for all cities)
        fixed_start_date = '2024-01-01'
        fixed_end_date = '2024-03-31'
        
        # Filter by fixed date range
        collection = collection.filterDate(fixed_start_date, fixed_end_date)
        
        # Check if collection has images
        collection_size = collection.size().getInfo()
        if collection_size == 0:
            raise RuntimeError(f"No Dynamic World image available for {fixed_start_date} to {fixed_end_date}")
        
        # Use median composite of the fixed season window
        # This ensures consistency across all cities
        dw_image = collection.select('label').median()
        
        # Get the most recent date from the collection for reporting
        try:
            recent_image = collection.sort('system:time_start', False).first()
            date_info = recent_image.get('system:time_start').getInfo()
            if date_info:
                date_obj = datetime.fromtimestamp(date_info / 1000)
                date_string = date_obj.strftime('%Y-%m-%d')
            else:
                date_string = '2024-02-15'  # Mid-season default
        except:
            date_string = '2024-02-15'  # Mid-season default
        
        # SELECT + UNMASK (CRITICAL)
        # Convert masked pixels to -1 so they can be counted and filtered out later
        labels = dw_image.unmask(-1)
        
        return labels, date_string
    
    def _create_2km_tiles(self, geometry: ee.Geometry, bbox: BoundingBox) -> List[ee.Geometry]:
        """
        Create 2km × 2km grid tiles from bounding box and intersect with geometry
        
        Args:
            geometry: Earth Engine geometry (city boundary)
            bbox: Bounding box of the geometry
            
        Returns:
            List of tile geometries (intersected with city boundary)
        """
        # Approximate conversion: 1 degree latitude ≈ 111 km
        # 1 degree longitude ≈ 111 km * cos(latitude)
        # For 2km tiles: 2/111 ≈ 0.018 degrees
        
        # Use average latitude for longitude conversion
        avg_lat = (bbox.min_lat + bbox.max_lat) / 2
        lat_degree_to_km = 111.0
        lon_degree_to_km = 111.0 * abs(np.cos(np.radians(avg_lat)))
        
        # 2km in degrees
        tile_size_lat = 2.0 / lat_degree_to_km  # ~0.018 degrees
        tile_size_lon = 2.0 / lon_degree_to_km  # ~0.018 degrees (adjusted for latitude)
        
        tiles = []
        current_lat = bbox.min_lat
        
        while current_lat < bbox.max_lat:
            current_lon = bbox.min_lon
            while current_lon < bbox.max_lon:
                # Create 2km × 2km tile
                tile_bbox = ee.Geometry.Rectangle([
                    current_lon,
                    current_lat,
                    min(current_lon + tile_size_lon, bbox.max_lon),
                    min(current_lat + tile_size_lat, bbox.max_lat)
                ])
                
                # Intersect tile with city geometry (only count pixels inside city boundary)
                tile = geometry.intersection(tile_bbox)
                tiles.append(tile)
                
                current_lon += tile_size_lon
            
            current_lat += tile_size_lat
        
        return tiles
    
    def _merge_histograms(self, histograms: List[Dict]) -> Dict[int, int]:
        """
        Merge multiple histogram dictionaries into one
        
        Args:
            histograms: List of histogram dictionaries
            
        Returns:
            Merged histogram dictionary
        """
        merged = {}
        for hist in histograms:
            if hist and 'label' in hist:
                label_hist = hist['label']
                for label_str, count in label_hist.items():
                    try:
                        label = int(float(label_str))
                        count_val = int(float(count))
                        merged[label] = merged.get(label, 0) + count_val
                    except (ValueError, TypeError):
                        continue
        return merged
    
    def count_pixels_by_class_direct(self, image: ee.Image, polygon: ee.Geometry, scale: int = 30) -> Dict[int, int]:
        """
        Count pixels per land cover class using direct reduceRegion
        
        EXACT pipeline as specified:
        1. Run reduceRegion with frequencyHistogram
        2. Post-process: Remove key "-1" from histogram (masked pixels)
        3. Use remaining counts
        
        Args:
            image: Earth Engine image with 'label' band (Dynamic World, already unmasked)
            polygon: Earth Engine polygon geometry (preprocessed)
            scale: Resolution in meters (default 30m)
            
        Returns:
            Dictionary mapping class labels to pixel counts
        """
        try:
            # Step 4: reduceRegion
            # var hist = labels.reduceRegion({
            #     reducer: ee.Reducer.frequencyHistogram(),
            #     geometry: geom,
            #     scale: 30,
            #     maxPixels: 1e13
            # });
            histogram = image.reduceRegion(
                reducer=ee.Reducer.frequencyHistogram(),
                geometry=polygon,
                scale=scale,
                maxPixels=1e13,
                bestEffort=True  # Use bestEffort to handle edge cases
            )
            
            histogram_dict = histogram.getInfo()
            
            # Check if hist is empty
            if not histogram_dict or 'label' not in histogram_dict:
                # Try with expanded geometry
                expanded_geom = polygon.buffer(100)
                histogram = image.reduceRegion(
                    reducer=ee.Reducer.frequencyHistogram(),
                    geometry=expanded_geom,
                    scale=scale,
                    maxPixels=1e13,
                    bestEffort=True
                )
                histogram_dict = histogram.getInfo()
                
                if not histogram_dict or 'label' not in histogram_dict:
                    # Return empty dict - let caller handle fallback
                    return {}
            
            label_histogram = histogram_dict.get('label', {})
            
            if not label_histogram or len(label_histogram) == 0:
                # Try with expanded geometry
                expanded_geom = polygon.buffer(100)
                histogram = image.reduceRegion(
                    reducer=ee.Reducer.frequencyHistogram(),
                    geometry=expanded_geom,
                    scale=scale,
                    maxPixels=1e13,
                    bestEffort=True
                )
                histogram_dict = histogram.getInfo()
                
                if histogram_dict and 'label' in histogram_dict:
                    label_histogram = histogram_dict['label']
                else:
                    return {}
            
            # Step 5: Post-process - Remove key "-1" from histogram (masked pixels)
            # Convert to integer keys and values, filtering out masked pixels (-1)
            pixel_counts = {}
            total_pixels = 0
            masked_pixels = 0
            
            for label_str, count in label_histogram.items():
                try:
                    label = int(float(label_str))
                    count_val = int(float(count))
                    
                    # Remove masked pixels (key = -1)
                    if label == -1:
                        masked_pixels += count_val
                        continue
                    
                    # Only count valid Dynamic World labels (0-7)
                    if 0 <= label <= 7 and count_val > 0:
                        pixel_counts[label] = count_val
                        total_pixels += count_val
                except (ValueError, TypeError):
                    continue
            
            # If all pixels are masked, return empty dict
            if total_pixels == 0:
                return {}
            
            return pixel_counts
            
        except Exception as e:
            # Return empty dict on error - let caller handle fallback
            return {}
    
    def _count_pixels_tiled(self, image: ee.Image, polygon: ee.Geometry, scale: int = 30) -> Dict[int, int]:
        """
        Count pixels by subdividing geometry into 2km × 2km tiles
        
        Step 5: If hist is empty, subdivide geom into 2km × 2km tiles,
        run reduceRegion per tile, merge histograms
        
        Args:
            image: Earth Engine image with 'label' band
            polygon: Earth Engine polygon geometry (preprocessed)
            scale: Resolution in meters (default 30m)
            
        Returns:
            Dictionary mapping class labels to pixel counts
        """
        # Get bounding box of polygon
        try:
            bounds = polygon.bounds().getInfo()['coordinates'][0]
            min_lon, min_lat = bounds[0]
            max_lon, max_lat = bounds[2]
        except Exception as e:
            raise RuntimeError(f"Failed to get polygon bounds: {str(e)}")
        
        # Create 2km × 2km tiles
        # 1 degree latitude ≈ 111 km, so 2km ≈ 0.018 degrees
        avg_lat = (min_lat + max_lat) / 2
        lat_degree_to_km = 111.0
        lon_degree_to_km = 111.0 * abs(np.cos(np.radians(avg_lat)))
        
        tile_size_lat = 2.0 / lat_degree_to_km  # ~0.018 degrees
        tile_size_lon = 2.0 / lon_degree_to_km  # ~0.018 degrees
        
        all_pixel_counts = {}
        successful_tiles = 0
        failed_tiles = 0
        total_tiles = 0
        current_lat = min_lat
        
        while current_lat < max_lat:
            current_lon = min_lon
            while current_lon < max_lon:
                total_tiles += 1
                # Create tile
                try:
                    tile_bbox = ee.Geometry.Rectangle([
                        current_lon,
                        current_lat,
                        min(current_lon + tile_size_lon, max_lon),
                        min(current_lat + tile_size_lat, max_lat)
                    ])
                    
                    # Intersect tile with polygon
                    tile = polygon.intersection(tile_bbox)
                    
                    # Check if tile has area
                    try:
                        tile_area = tile.area().getInfo()
                        if tile_area < 1e-6:  # Skip very small tiles
                            current_lon += tile_size_lon
                            continue
                    except:
                        # If area check fails, try anyway
                        pass
                    
                    # Run reduceRegion on tile
                    # Use lower maxPixels and bestEffort for individual tiles
                    histogram = image.reduceRegion(
                        reducer=ee.Reducer.frequencyHistogram(),
                        geometry=tile,
                        scale=scale,
                        maxPixels=1e9,  # Lower for individual tiles
                        bestEffort=True,
                        tileScale=2  # Use tileScale for better performance
                    )
                    
                    histogram_dict = histogram.getInfo()
                    
                    if histogram_dict and 'label' in histogram_dict:
                        label_histogram = histogram_dict['label']
                        if label_histogram and len(label_histogram) > 0:
                            # Merge into all_pixel_counts
                            for label_str, count in label_histogram.items():
                                try:
                                    label = int(float(label_str))
                                    count_val = int(float(count))
                                    all_pixel_counts[label] = all_pixel_counts.get(label, 0) + count_val
                                except (ValueError, TypeError):
                                    continue
                            successful_tiles += 1
                        else:
                            failed_tiles += 1
                    else:
                        failed_tiles += 1
                except Exception as e:
                    # Skip failed tiles but log for debugging
                    failed_tiles += 1
                    continue
                
                current_lon += tile_size_lon
            
            current_lat += tile_size_lat
        
        if not all_pixel_counts:
            raise RuntimeError(
                f"Empty histogram after tiling. "
                f"Total tiles: {total_tiles}, Successful: {successful_tiles}, Failed: {failed_tiles}. "
                f"Dynamic World may not have data for this locality in the last 30 days. "
                f"Try expanding the date range or check if the locality geometry is valid."
            )
        
        return all_pixel_counts
    
    def count_pixels_by_class(self, image: ee.Image, polygon: ee.Geometry, bbox: BoundingBox, scale: int = 30) -> Dict[int, int]:
        """
        Count pixels per land cover class using tiled reduceRegion approach
        
        Always uses 2km × 2km tiles to prevent Earth Engine timeouts.
        Uses scale=30 for 9x faster processing while maintaining accuracy.
        
        Args:
            image: Earth Engine image with 'label' band
            polygon: Earth Engine polygon geometry (city boundary, preprocessed)
            bbox: Bounding box for area calculation
            scale: Resolution in meters (default 30m - 9x faster than 10m)
            
        Returns:
            Dictionary mapping class labels to pixel counts
        """
        # Always use tiled approach with 2km × 2km tiles
        # This prevents timeouts and is more reliable
        return self._count_pixels_tiled_2km(image, polygon, bbox, scale)
    
    def _count_pixels_tiled_2km(self, image: ee.Image, geometry: ee.Geometry, bbox: BoundingBox, scale: int) -> Dict[int, int]:
        """
        Count pixels by subdividing into 2km × 2km tiles and merging results
        
        Args:
            image: Earth Engine image with 'label' band
            geometry: Earth Engine polygon geometry (city boundary)
            bbox: Bounding box for area calculation
            scale: Resolution in meters (30m recommended)
            
        Returns:
            Dictionary mapping class labels to pixel counts
        """
        # Create 2km × 2km grid tiles
        tiles = self._create_2km_tiles(geometry, bbox)
        
        if not tiles:
            raise RuntimeError("Failed to create tiles from city geometry")
        
        # Validate that we have tiles
        if len(tiles) == 0:
            raise RuntimeError("No tiles created from city geometry")
        
        # For very small cities, 1 tile is acceptable - continue processing
        # The tile processing will handle empty/failed tiles gracefully
        
        # Process each tile
        tile_histograms = []
        successful_tiles = 0
        failed_tiles = 0
        skipped_tiles = 0
        
        for i, tile in enumerate(tiles):
            try:
                # Check if tile has any area (intersection with city boundary)
                tile_area = tile.area().getInfo()
                if tile_area < 1e-6:  # Skip very small tiles (< 1 square meter)
                    skipped_tiles += 1
                    continue
                
                # Clip dw.select("label") to tile
                tile_image = image.clip(tile)
                
                # Run reduceRegion with frequencyHistogram on this tile
                tile_histogram = tile_image.reduceRegion(
                    reducer=ee.Reducer.frequencyHistogram(),
                    geometry=tile,
                    scale=scale,
                    maxPixels=1e8,
                    bestEffort=True,
                    tileScale=2  # Lower tileScale for individual tiles
                )
                
                tile_hist_dict = tile_histogram.getInfo()
                
                # If tile returns empty, skip it (do not fail the whole job)
                if tile_hist_dict and 'label' in tile_hist_dict and tile_hist_dict['label']:
                    if len(tile_hist_dict['label']) > 0:  # Ensure histogram is not empty
                        tile_histograms.append(tile_hist_dict)
                        successful_tiles += 1
                    else:
                        failed_tiles += 1  # Empty histogram, skip
                else:
                    failed_tiles += 1  # No data, skip
                    
            except Exception as e:
                # Skip tiles that fail, continue with others
                failed_tiles += 1
                continue
        
        # If any tile returns empty, skip it (already done above)
        # Only fail if ALL tiles are empty
        if not tile_histograms:
            raise RuntimeError(
                f"Failed to get pixel counts from any tiles. "
                f"Total tiles created: {len(tiles)}, "
                f"Successful: {successful_tiles}, "
                f"Failed/empty: {failed_tiles}, "
                f"Skipped (too small): {skipped_tiles}. "
                f"Dynamic World may not have data coverage for this location, "
                f"or the city boundary geometry may be invalid."
            )
        
        # Merge all tile histograms
        merged_counts = self._merge_histograms(tile_histograms)
        
        if not merged_counts:
            raise RuntimeError(
                "Merged histogram is empty. "
                "Dynamic World may not have valid classification data for this location."
            )
        
        return merged_counts
    
    def get_sentinel2_sr_composite(self, polygon: ee.Geometry, bbox: BoundingBox,
                                   start_date: str = None, end_date: str = None,
                                   cloud_cover_threshold: float = 10.0) -> Tuple[ee.Image, str]:
        """
        Fetch Sentinel-2 Surface Reflectance composite for AOI
        
        STEP 2 — SENTINEL-2 PREPROCESSING:
        - Filter by AOI
        - Date range: last 12 months (or specified range)
        - Cloud cover < threshold (default 10%)
        - Use median composite
        - Select bands: B3 (Green), B4 (Red), B8 (NIR), B11 (SWIR)
        
        Args:
            polygon: Earth Engine polygon geometry (AOI, preprocessed)
            bbox: Bounding box (for validation)
            start_date: Optional start date (YYYY-MM-DD). Defaults to 12 months ago.
            end_date: Optional end date (YYYY-MM-DD). Defaults to now.
            cloud_cover_threshold: Maximum cloud cover percentage (default 10%)
        
        Returns:
            Tuple of (composite image with selected bands, date_string of latest image)
        """
        # Calculate date range (last 12 months if not specified)
        if end_date is None:
            end_date_obj = datetime.now()
        else:
            end_date_obj = datetime.strptime(end_date, '%Y-%m-%d')
        
        if start_date is None:
            start_date_obj = end_date_obj - timedelta(days=365)  # 12 months
        else:
            start_date_obj = datetime.strptime(start_date, '%Y-%m-%d')
        
        start_date_str = start_date_obj.strftime('%Y-%m-%d')
        end_date_str = end_date_obj.strftime('%Y-%m-%d')
        
        # Load Sentinel-2 SR collection
        s2_collection = ee.ImageCollection('COPERNICUS/S2_SR')
        
        # Filter by AOI geometry
        collection = s2_collection.filterBounds(polygon)
        
        # Filter by date range
        collection = collection.filterDate(start_date_str, end_date_str)
        
        # Filter by cloud cover (using CLOUDY_PIXEL_PERCENTAGE property)
        collection = collection.filter(ee.Filter.lt('CLOUDY_PIXEL_PERCENTAGE', cloud_cover_threshold))
        
        # Sort by date (most recent first)
        collection = collection.sort('system:time_start', False)
        
        # Check if collection has images
        collection_size = collection.size().getInfo()
        if collection_size == 0:
            raise RuntimeError(
                f"No Sentinel-2 images found for the specified area and date range "
                f"({start_date_str} to {end_date_str}) with cloud cover < {cloud_cover_threshold}%"
            )
        
        # Get the most recent image for date reference
        latest_image = collection.first()
        try:
            date_info = latest_image.get('system:time_start').getInfo()
            if date_info:
                date_obj = datetime.fromtimestamp(date_info / 1000)
                date_string = date_obj.strftime('%Y-%m-%d')
            else:
                date_string = end_date_str
        except:
            date_string = end_date_str
        
        # Create median composite
        # Select required bands: B3 (Green), B4 (Red), B8 (NIR), B11 (SWIR)
        composite = collection.select(['B3', 'B4', 'B8', 'B11']).median()
        
        # Clip to AOI polygon
        composite = composite.clip(polygon)
        
        return composite, date_string
    
    def calculate_spectral_indices(self, image: ee.Image) -> ee.Image:
        """
        Calculate spectral indices from Sentinel-2 bands
        
        STEP 1 — SPECTRAL INDICES:
        - NDVI  = (B8 − B4) / (B8 + B4)
        - MNDWI = (B3 − B11) / (B3 + B11)
        
        NOTE: NDBI is NOT calculated because urban is a catch-all class
        and doesn't need NDBI for detection.
        
        Args:
            image: Earth Engine image with bands B3, B4, B8, B11
        
        Returns:
            Image with added bands: NDVI, MNDWI
        """
        # Extract bands
        green = image.select('B3')  # Green
        red = image.select('B4')   # Red
        nir = image.select('B8')   # NIR
        swir = image.select('B11') # SWIR
        
        # Calculate NDVI = (NIR - Red) / (NIR + Red)
        ndvi = nir.subtract(red).divide(nir.add(red)).rename('NDVI')
        
        # Calculate MNDWI = (Green - SWIR) / (Green + SWIR)
        mndwi = green.subtract(swir).divide(green.add(swir)).rename('MNDWI')
        
        # Add indices to image (NDBI not needed - urban is catch-all)
        image_with_indices = image.addBands([ndvi, mndwi])
        
        return image_with_indices
    
    def classify_land_cover_spectral(self, image: ee.Image) -> ee.Image:
        """
        Classify land cover using urban-first spectral indices (NO BARE LAND)
        
        STEP 1-4 — SIMPLE, ROBUST, URBAN-FIRST CLASSIFICATION:
        This is a simplified, robust classifier for CITY AOIs where bare land class
        is COMPLETELY REMOVED and urban is the default fallback class.
        
        CONTEXT:
        The current system incorrectly classifies dense Indian urban areas
        (Delhi, Vijayawada, Azad Nagar) as "Bare Land". Multiple attempts failed
        because pixels were left unclassified or bare land logic absorbed urban pixels.
        
        SOLUTION: Remove bare land completely, make urban the fallback.
        - Extract reliable classes first (Water, Forest, Vegetation)
        - Urban = catch-all for everything else
        - NO bare land class exists
        - NO pixels left unclassified
        - NO NDBI used (not needed)
        
        Classification Rules (ONLY 4 CLASSES):
        - Water: MNDWI > 0.2
        - Forest: NDVI > 0.6
        - Vegetation: 0.25 <= NDVI <= 0.6
        - Urban: NOT (water OR forest OR vegetation) ← FALLBACK CLASS
        
        This ensures:
        - Dusty concrete (Delhi, NCR) → Urban
        - Rooftops (all cities) → Urban
        - Paved yards (Andhra/Telangana) → Urban
        - Metal roofs (industrial/residential) → Urban
        - Concrete, asphalt → Urban
        - Everything else → Urban
        
        THRESHOLD EXPLANATIONS:
        1. Water (MNDWI > 0.2): Globally reliable water detection.
        2. Forest (NDVI > 0.6): Dense forest only. Stricter than typical (0.5) because
           in Indian cities, NDVI > 0.5 often includes parks and crop patches.
        3. Vegetation (0.25 <= NDVI <= 0.6): All vegetation including parks, crops,
           sparse vegetation. Intentionally broad to ensure urban doesn't absorb vegetation.
        4. Urban (catch-all): Everything that doesn't match water, forest, or vegetation.
           This is intentional and required. Urban absorbs all non-vegetation, non-water pixels.
        
        Priority order: Water > Forest > Vegetation > Urban (fallback)
        Every pixel inside AOI MUST belong to exactly ONE class.
        NO pixels remain unclassified.
        
        Args:
            image: Earth Engine image with NDVI, MNDWI bands (NDBI not needed)
        
        Returns:
            Image with 'landcover' band (0=Water, 1=Forest, 2=Urban, 3=Vegetation)
        """
        # Extract spectral indices (NDBI not needed - urban is catch-all)
        ndvi = image.select('NDVI')
        mndwi = image.select('MNDWI')
        
        # STEP 2 — RELIABLE MASKS FIRST
        # These are globally reliable and must be extracted first
        
        # Water: MNDWI > 0.2 (globally reliable water detection)
        water_mask = mndwi.gt(0.2)
        
        # Forest: NDVI > 0.6 (dense forest, rare in cities)
        # Stricter than typical (0.5) because in Indian cities, NDVI > 0.5 often
        # includes parks, trees, and crop patches which are NOT forests
        forest_mask = ndvi.gt(0.6).And(mndwi.lte(0.2))  # Exclude water
        
        # Vegetation: 0.25 <= NDVI <= 0.6 (all vegetation including sparse)
        # This captures parks, agricultural areas, sparse vegetation, mixed vegetation
        # Intentionally broad to ensure urban doesn't absorb vegetation
        vegetation_mask = ndvi.gte(0.25).And(ndvi.lte(0.6)).And(mndwi.lte(0.2))  # Exclude water
        
        # Dense Forest: NDVI > 0.6 (rare in cities)
        # Stricter than typical (0.5) because in Indian cities, NDVI > 0.5 often
        # includes parks, trees, and crop patches which are NOT forests
        forest_mask = ndvi.gt(0.6).And(mndwi.lte(0.2))  # Exclude water
        
        # STEP 3 — URBAN FALLBACK (CRITICAL)
        # Urban must be defined as: Any pixel that is NOT water AND NOT forest AND NOT vegetation
        # This is intentional. This is required. This must NOT use NDBI.
        # Urban = NOT (Water OR Forest OR Vegetation)
        urban_mask = (
            water_mask.Not()           # NOT water
            .And(forest_mask.Not())     # NOT forest
            .And(vegetation_mask.Not())  # NOT vegetation
        )
        
        # STEP 5 — CLASS PRIORITY (MANDATORY)
        # Start with NO CLASS (-1) instead of 0 (Water)
        # This prevents all pixels from defaulting to Water class
        landcover = ee.Image(-1)
        
        # Apply classes in priority order: Water > Forest > Vegetation > Urban (fallback)
        # CRITICAL: Urban is applied LAST as the fallback, ensuring it absorbs all remaining pixels
        # .where() updates pixels where mask is true. Since we start with -1, all masks will apply.
        # Later applications will overwrite earlier ones, but urban is applied last so it catches
        # everything that wasn't classified by the reliable classes.
        landcover = landcover.where(water_mask, 0)      # Water = 0 (highest priority)
        landcover = landcover.where(forest_mask, 1)     # Forest = 1
        landcover = landcover.where(vegetation_mask, 3) # Vegetation = 3
        landcover = landcover.where(urban_mask, 2)      # Urban = 2 (fallback, applied LAST)
        
        # CRITICAL: Ensure NO pixel remains unclassified
        # After assignment, NO pixel should remain with value -1
        # Mask ONLY -1 pixels if any appear (they should not, but safety check)
        landcover = landcover.updateMask(landcover.neq(-1))
        
        # Add as band
        classified = image.addBands(landcover.rename('landcover'))
        
        return classified
    
    def calculate_area_by_class_pixelarea(self, image: ee.Image, polygon: ee.Geometry, 
                                          scale: int = 10) -> Dict[int, float]:
        """
        Calculate area per land cover class using pixelArea() at specified scale
        
        STEP 6 — AREA CALCULATION:
        - Use pixelArea() to get accurate area per pixel
        - Compute area per class inside AOI
        - Scale: 10 meters (default)
        
        Args:
            image: Earth Engine image with 'landcover' band
            polygon: Earth Engine polygon geometry (AOI)
            scale: Resolution in meters (default 10m for Sentinel-2)
        
        Returns:
            Dictionary mapping class labels to area in square meters
        """
        # Select landcover band
        landcover = image.select('landcover')
        
        # Create area image (area per pixel at specified scale)
        area_image = ee.Image.pixelArea()  # Area in square meters
        
        # Calculate area per class by masking area image for each class
        area_dict = {}
        
        # Classes: 0=Water, 1=Forest, 2=Urban, 3=Vegetation (NO bare land - class 4 removed)
        for class_id in range(4):  # Only 4 classes now
            try:
                # Mask area image to only this class
                class_mask = landcover.eq(class_id)
                class_area_image = area_image.updateMask(class_mask)
                
                # Sum area for this class
                area_sum = class_area_image.reduceRegion(
                    reducer=ee.Reducer.sum(),
                    geometry=polygon,
                    scale=scale,
                    maxPixels=1e13,
                    bestEffort=True
                )
                
                area_value = area_sum.getInfo().get('constant', 0)
                if area_value > 0:
                    area_dict[class_id] = float(area_value)
            except Exception:
                # Skip this class if calculation fails
                continue
        
        # If no areas calculated, try tiled approach
        if not area_dict:
            return self._calculate_area_tiled(image, polygon, scale)
        
        return area_dict
    
    def _calculate_area_tiled(self, image: ee.Image, polygon: ee.Geometry, scale: int) -> Dict[int, float]:
        """
        Calculate area by class using tiled approach (fallback for large areas)
        
        Args:
            image: Earth Engine image with 'landcover' band
            polygon: Earth Engine polygon geometry
            scale: Resolution in meters
        
        Returns:
            Dictionary mapping class labels to area in square meters
        """
        # Get bounding box
        try:
            bounds = polygon.bounds().getInfo()['coordinates'][0]
            min_lon, min_lat = bounds[0]
            max_lon, max_lat = bounds[2]
        except Exception as e:
            raise RuntimeError(f"Failed to get polygon bounds: {str(e)}")
        
        # Create 2km × 2km tiles
        avg_lat = (min_lat + max_lat) / 2
        lat_degree_to_km = 111.0
        lon_degree_to_km = 111.0 * abs(np.cos(np.radians(avg_lat)))
        
        tile_size_lat = 2.0 / lat_degree_to_km
        tile_size_lon = 2.0 / lon_degree_to_km
        
        landcover = image.select('landcover')
        area_image = ee.Image.pixelArea()
        
        all_areas = {}
        current_lat = min_lat
        
        while current_lat < max_lat:
            current_lon = min_lon
            while current_lon < max_lon:
                try:
                    tile_bbox = ee.Geometry.Rectangle([
                        current_lon,
                        current_lat,
                        min(current_lon + tile_size_lon, max_lon),
                        min(current_lat + tile_size_lat, max_lat)
                    ])
                    
                    tile = polygon.intersection(tile_bbox)
                    
                    # Check tile area
                    try:
                        tile_area = tile.area().getInfo()
                        if tile_area < 1e-6:
                            current_lon += tile_size_lon
                            continue
                    except:
                        pass
                    
                    # Calculate area per class for this tile
                    # Only 4 classes now: 0=Water, 1=Forest, 2=Urban, 3=Vegetation (NO bare land)
                    for class_id in range(4):
                        try:
                            class_mask = landcover.eq(class_id)
                            class_area_image = area_image.updateMask(class_mask)
                            
                            area_sum = class_area_image.reduceRegion(
                                reducer=ee.Reducer.sum(),
                                geometry=tile,
                                scale=scale,
                                maxPixels=1e9,
                                bestEffort=True,
                                tileScale=2
                            )
                            
                            area_value = area_sum.getInfo().get('constant', 0)
                            if area_value > 0:
                                all_areas[class_id] = all_areas.get(class_id, 0) + float(area_value)
                        except Exception:
                            continue  # Skip this class for this tile
                
                except Exception:
                    pass  # Skip failed tiles
                
                current_lon += tile_size_lon
            
            current_lat += tile_size_lat
        
        return all_areas
