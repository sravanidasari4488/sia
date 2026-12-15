import numpy as np
import ee
from typing import Dict, Tuple, List
from .models import LandCoverResult


class SpectralIndexClassifier:
    """Land cover classification using Sentinel-2 spectral indices (NO BARE LAND)"""
    
    # Class mapping for spectral index classification
    # 0 = Water
    # 1 = Forest (Dense Vegetation)
    # 2 = Urban (Built-up) - FALLBACK CLASS
    # 3 = Vegetation (Sparse Vegetation)
    # NOTE: Bare Land class (4) is COMPLETELY REMOVED
    
    CLASS_LABELS = {
        0: 'Water',
        1: 'Forest',
        2: 'Urban',
        3: 'Vegetation'
    }
    
    def aggregate_areas_to_percentages(self, area_dict: Dict[int, float], 
                                       total_aoi_area: float) -> LandCoverResult:
        """
        Convert area dictionary to LandCoverResult with percentages
        
        NOTE: Bare land class is COMPLETELY REMOVED. All non-vegetation, non-water
        pixels are classified as urban (the fallback class).
        
        Args:
            area_dict: Dictionary mapping class IDs to area in square meters
            total_aoi_area: Total AOI area in square meters
        
        Returns:
            LandCoverResult with percentages (bare_land class removed)
        """
        if not area_dict:
            raise ValueError("No area data provided")
        
        if total_aoi_area <= 0:
            raise ValueError("Total AOI area must be greater than 0")
        
        # Extract areas per class (NO bare land - class 4 removed)
        water_area = area_dict.get(0, 0.0)      # Water
        forest_area = area_dict.get(1, 0.0)     # Forest
        urban_area = area_dict.get(2, 0.0)      # Urban (fallback)
        vegetation_area = area_dict.get(3, 0.0)  # Vegetation
        
        # Calculate percentages
        water_pct = (water_area / total_aoi_area) * 100
        forest_pct = (forest_area / total_aoi_area) * 100
        urban_pct = (urban_area / total_aoi_area) * 100
        vegetation_pct = (vegetation_area / total_aoi_area) * 100
        
        # Calculate total pixels (approximate, based on 10m resolution)
        # Each pixel is 10m × 10m = 100 m²
        total_pixels = int(total_aoi_area / 100)
        
        # Validate that percentages sum to approximately 100%
        total_pct = water_pct + forest_pct + urban_pct + vegetation_pct
        if abs(total_pct - 100.0) > 5.0:  # Allow 5% tolerance for rounding
            raise ValueError(
                f"Total percentage ({total_pct:.2f}%) does not sum to ~100%. "
                f"This indicates classification or area calculation error."
            )
        
        return LandCoverResult(
            urban=urban_pct,
            forest=forest_pct,
            vegetation=vegetation_pct,
            water=water_pct,
            total_pixels=total_pixels
        )
    
    def validate_urban_city_results(self, land_cover: LandCoverResult, 
                                    city_name: str = "") -> List[str]:
        """
        STEP 7 — VALIDATION RULES
        
        If AOI is urban:
        - Urban < 60% → flag warning
        - Bare land > 20% → flag warning
        - Forest > 10% → flag warning
        
        These thresholds are optimized for Indian urban areas:
        - Urban < 60%: For dense urban areas like Azadpur Transport Centre, we expect 70-90% urban.
          If it's below 60%, there may be classification issues.
        - Bare land > 20%: In urban areas, bare land should be minimal (<10%). If it's >20%,
          it likely means impervious surfaces are being misclassified as bare land.
        - Forest > 10%: Indian cities typically have <5% forest. If it's >10%, parks/crops
          may be misclassified as forest.
        
        Args:
            land_cover: LandCoverResult with percentages
            city_name: Optional city name for context
        
        Returns:
            List of warning messages (empty if no warnings)
        """
        warnings = []
        
        # Check for urban cities (heuristic: if urban > 30%, consider it urban)
        is_urban_city = land_cover.urban > 30.0
        
        if is_urban_city:
            if land_cover.urban < 60.0:
                warnings.append(
                    f"Low urban percentage ({land_cover.urban:.1f}%) for urban city. "
                    f"Expected dense urban areas (e.g., Azadpur Transport Centre) to have 70-90% urban. "
                    f"This may indicate classification issues or the area has significant green space."
                )
            
            if land_cover.forest > 10.0:
                warnings.append(
                    f"High forest percentage ({land_cover.forest:.1f}%) for urban city. "
                    f"Expected Indian cities to have <5% forest. "
                    f"This may indicate that parks, trees, or crop patches are being misclassified as forest."
                )
        
        return warnings


class LandCoverClassifier:
    """Land cover classification using Google Dynamic World model with India-aware contextual scoring"""
    
    # Dynamic World label mapping
    # 0 = Water
    # 1 = Trees
    # 2 = Grass
    # 3 = Flooded vegetation
    # 4 = Crops
    # 5 = Shrub & scrub
    # 6 = Built area
    # 7 = Bare ground
    # 8 = Snow & ice
    
    DYNAMIC_WORLD_LABELS = {
        0: 'Water',
        1: 'Trees',
        2: 'Grass',
        3: 'Flooded vegetation',
        4: 'Crops',
        5: 'Shrub & scrub',
        6: 'Built area',
        7: 'Bare ground',
        8: 'Snow & ice'
    }
    
    @staticmethod
    def _serialize_metadata(metadata: Dict) -> Dict:
        """
        Recursively convert metadata to JSON-serializable format.
        Converts numpy types, numpy booleans, and other non-serializable types to native Python types.
        """
        if not isinstance(metadata, dict):
            if isinstance(metadata, (np.integer, np.floating)):
                return float(metadata)
            elif isinstance(metadata, np.bool_):
                return bool(metadata)
            return metadata
        
        serialized = {}
        for key, value in metadata.items():
            if isinstance(value, (np.integer, np.floating)):
                serialized[key] = float(value)
            elif isinstance(value, np.bool_):
                serialized[key] = bool(value)
            elif isinstance(value, bool):
                serialized[key] = bool(value)  # Ensure native Python bool
            elif isinstance(value, (int, float)):
                serialized[key] = value  # Native types are fine
            elif isinstance(value, dict):
                serialized[key] = LandCoverClassifier._serialize_metadata(value)
            elif isinstance(value, list):
                serialized[key] = [
                    LandCoverClassifier._serialize_metadata(item) if isinstance(item, dict) else (
                        bool(item) if isinstance(item, np.bool_) else (
                            float(item) if isinstance(item, (np.integer, np.floating)) else item
                        )
                    )
                    for item in value
                ]
            else:
                serialized[key] = value
        
        return serialized
    
    @staticmethod
    def compute_urban_likelihood_score(pixel_counts: Dict[int, int], 
                                       osm_context: Dict) -> Tuple[float, Dict[str, float]]:
        """
        Compute urban likelihood scores for India-specific context-aware classification.
        
        For each pixel class, compute base score, then apply contextual multipliers.
        Sum scores across all pixels to get total urban likelihood.
        
        Args:
            pixel_counts: Dictionary mapping Dynamic World class IDs to pixel counts
            osm_context: OSM urban context data (road density, building density, etc.)
            
        Returns:
            Tuple of (total_urban_likelihood, score_breakdown)
        """
        # Base urban likelihood scores per class
        base_scores = {
            0: 0.0,   # Water
            1: 0.2,   # Trees (tree-lined streets)
            2: 0.3,   # Grass (urban lawns, medians)
            3: 0.0,   # Flooded vegetation
            4: 0.0,   # Crops
            5: 0.0,   # Shrub & scrub
            6: 1.0,   # Built area
            7: 0.6,   # Bare ground (roads, courtyards)
            8: 0.0    # Snow & ice
        }
        
        # Compute contextual multipliers (India-specific)
        contextual_multiplier = 1.0
        
        # Road density multiplier
        road_density = osm_context.get('road_density_km_per_km2', 0.0)
        if road_density > 6.0:
            contextual_multiplier *= 1.3
        
        # Building density multiplier
        building_density = osm_context.get('building_density_pct', 0.0)
        if building_density > 30.0:
            contextual_multiplier *= 1.4
        
        # Municipal boundary multiplier
        is_municipal = osm_context.get('is_municipal', False)
        if is_municipal:
            contextual_multiplier *= 1.2
        
        # Note: Population density would require additional data source
        # For now, we use building density as a proxy
        
        # Compute total urban likelihood
        total_likelihood = 0.0
        score_breakdown = {
            'contextual_multiplier': contextual_multiplier,
            'multiplier_factors': {}
        }
        
        # Store multiplier factors for explanation
        if road_density > 6.0:
            score_breakdown['multiplier_factors']['road_density'] = 1.3
        if building_density > 30.0:
            score_breakdown['multiplier_factors']['building_density'] = 1.4
        if is_municipal:
            score_breakdown['multiplier_factors']['municipal'] = 1.2
        
        for class_id, count in pixel_counts.items():
            if class_id == -1 or class_id == 8:  # Skip masked pixels and snow
                continue
            
            base_score = base_scores.get(class_id, 0.0)
            # Apply contextual multiplier
            pixel_likelihood = base_score * contextual_multiplier
            # Clamp to [0, 1]
            pixel_likelihood = max(0.0, min(1.0, pixel_likelihood))
            
            # Weight by pixel count
            class_likelihood = pixel_likelihood * count
            total_likelihood += class_likelihood
            
            if class_id in base_scores:
                score_breakdown[f'class_{class_id}'] = {
                    'base_score': base_score,
                    'multiplier': contextual_multiplier,
                    'final_score': pixel_likelihood,
                    'pixel_count': count,
                    'weighted_likelihood': class_likelihood
                }
        
        return total_likelihood, score_breakdown
    
    def aggregate_classes(self, pixel_counts: Dict[int, int], 
                         osm_context: Dict = None, 
                         image: ee.Image = None,
                         polygon: ee.Geometry = None) -> Tuple[LandCoverResult, Dict]:
        """
        Aggregate Dynamic World class counts into land cover percentages.

        Water = 0; Built = 6; Bare = 7; Vegetation = grass, crops, shrub (2, 4, 5).
        Trees (1) count as forest only when their total area exceeds 0.25 km2,
        otherwise as vegetation. Flooded vegetation (3) stays in the total but in
        no group. Snow/ice (8) and masked pixels are excluded from the total.

        osm_context, image and polygon are unused and kept for compatibility.
        """

        if not pixel_counts:
            raise ValueError("No pixel counts provided")
        
        # Calculate total pixels (excluding masked pixels with value -1 and snow/ice)
        total_pixels = sum(v for k, v in pixel_counts.items() if k != -1 and k != 8)
        
        if total_pixels == 0:
            raise ValueError("No pixels found in the specified area. The location may have no data.")
        
        # Get raw counts per Dynamic World class
        water = pixel_counts.get(0, 0)        # Water
        trees = pixel_counts.get(1, 0)        # Trees
        grass = pixel_counts.get(2, 0)       # Grass
        flooded_veg = pixel_counts.get(3, 0) # Flooded vegetation (EXCLUDED)
        crops = pixel_counts.get(4, 0)       # Crops
        shrub = pixel_counts.get(5, 0)       # Shrub & scrub
        built_area = pixel_counts.get(6, 0)  # Built area
        bare_ground = pixel_counts.get(7, 0) # Bare ground
        
        # STRICT CLASS MAPPING
        
        # Forest: Trees (1) ONLY if contiguous patch area > 0.25 km²
        # At scale=30m, each pixel = 30m × 30m = 900 m² = 0.0009 km²
        tree_area_km2 = trees * 0.0009  # Approximate area in km²
        
        if tree_area_km2 > 0.25:
            # Valid forest: Trees (1) only
            forest_count = trees
            # Remaining vegetation excludes trees
            base_vegetation_count = grass + crops + shrub
        else:
            # Invalid forest: Classify trees as vegetation
            forest_count = 0
            base_vegetation_count = grass + crops + shrub + trees
        
        vegetation_count = base_vegetation_count
        urban_count = built_area

        urban_pct = urban_count / total_pixels * 100
        forest_pct = forest_count / total_pixels * 100
        vegetation_pct = vegetation_count / total_pixels * 100
        water_pct = water / total_pixels * 100
        bare_pct = bare_ground / total_pixels * 100

        metadata = {
            'year': '2024',
            'season': 'Jan-Mar',
            'total_pixels': total_pixels,
            'tree_area_km2': round(tree_area_km2, 4),
            'forest_valid': tree_area_km2 > 0.25,
            'raw_class_counts': {
                'water': water,
                'trees': trees,
                'grass': grass,
                'flooded_vegetation': flooded_veg,
                'crops': crops,
                'shrub': shrub,
                'built_area': built_area,
                'bare_ground': bare_ground
            }
        }

        return LandCoverResult(
            urban=urban_pct,
            forest=forest_pct,
            vegetation=vegetation_pct,
            water=water_pct,
            bare=bare_pct,
            total_pixels=total_pixels
        ), metadata
